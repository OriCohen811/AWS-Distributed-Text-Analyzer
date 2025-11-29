package com.dsp;

import software.amazon.awssdk.services.s3.model.*;
import software.amazon.awssdk.services.sqs.model.*;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.core.ResponseInputStream;
import java.io.InputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.io.BufferedReader;
import java.io.InputStreamReader;

import edu.stanford.nlp.parser.lexparser.LexicalizedParser;
import edu.stanford.nlp.trees.Tree;
import edu.stanford.nlp.trees.GrammaticalStructure;
import edu.stanford.nlp.trees.GrammaticalStructureFactory;
import edu.stanford.nlp.trees.PennTreebankLanguagePack;
import edu.stanford.nlp.trees.TreebankLanguagePack;

import java.net.URL;
import java.net.URLConnection;
import java.nio.charset.StandardCharsets;
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Worker is a processing node in the distributed text analysis system.
 * Each Worker:
 * - Loads the Stanford NLP parser model from the classpath (packaged in the JAR)
 * - Continuously polls the worker-tasks-queue for sub-tasks
 * - Downloads text content from URLs
 * - Performs POS (Part-of-Speech), CONST (Constituency), or DEP (Dependency) parsing
 * - Uploads results to S3
 * - Sends completion messages to the worker-results-queue
 * - Self-terminates after 5 minutes of idleness
 * 
 * Workers are dynamically launched and terminated by the Manager.
 */
public class Worker extends EC2Node {

    /************************************************/
    /*       GLOBAL SINGLETON MODELS                */
    /************************************************/
    
    private static LexicalizedParser PARSER;
    private static GrammaticalStructureFactory GSF;

    private final AtomicBoolean _should_stop = new AtomicBoolean(false);
    private long _last_activity_time         = System.currentTimeMillis();
    private static final long _IDLE_TIMEOUT  = 300000;
    private static final String MODEL_PATH   = "edu/stanford/nlp/models/lexparser/englishPCFG.ser.gz";

    private String tasksQueueUrl;
    private String resultsQueueUrl;

    /**
     * Main entry point for the Worker application.
     * 
     * @param args Command line arguments (not used)
     */
    public static void main(String[] args) {
        new Worker().run();
    }

    /**
     * Constructs a new Worker instance.
     * Initializes AWS clients via the EC2Node superclass.
     */
    public Worker() {
        super();
    }

    /**
     * Initializes the Stanford NLP parser model and grammatical structure factory.
     * This method is synchronized to ensure the models are loaded only once across all threads.
     * 
     * The model is loaded from the resources directory: edu/stanford/nlp/models/lexparser/englishPCFG.ser.gz
     * The GSF (GrammaticalStructureFactory) is used for accurate dependency parsing.
     * 
     * @throws RuntimeException if the model file cannot be loaded
     */
    private static synchronized void initModels() {
        if (PARSER == null) {
            try {
                System.out.println("[INFO][WORKER] Loading Stanford NLP model (this may take time)...");
                PARSER = LexicalizedParser.loadModel(MODEL_PATH);
                TreebankLanguagePack tlp = new PennTreebankLanguagePack();
                GSF = tlp.grammaticalStructureFactory();
                System.out.println("[INFO][WORKER] Model loaded successfully.");

            } catch (Exception e) {
                System.err.println("[ERROR][WORKER] Error loading model: " + e.getMessage());
                e.printStackTrace();
                throw new RuntimeException("Failed to load NLP model from classpath", e);
            }
        }
    }

    /**
     * Main execution loop of the Worker.
     * 
     * Process:
     * 1. Initializes the NLP models from the classpath (packaged in JAR)
     * 2. Gets URLs for worker-tasks-queue and worker-results-queue
     * 3. Continuously polls for tasks until:
     *    - A stop signal is received (not currently implemented)
     *    - Idle timeout is reached (5 minutes without processing a task)
     * 4. For each received task message, calls process_message()
     * 5. On shutdown, attempts to self-terminate the EC2 instance
     */
    public void run() {
        try {
            initModels();

            tasksQueueUrl = sqs.getQueueUrl(b -> b.queueName("worker-tasks-queue")).queueUrl();
            resultsQueueUrl = sqs.getQueueUrl(b -> b.queueName("worker-results-queue")).queueUrl();

            System.out.println("[INFO][WORKER] Worker started. Tasks queue: " + tasksQueueUrl);
            System.out.println("[INFO][WORKER] Results queue: " + resultsQueueUrl);

            while (!_should_stop.get()) {
                long currentTime = System.currentTimeMillis();

                if (currentTime - _last_activity_time > _IDLE_TIMEOUT) {
                    System.out.println("[INFO][WORKER] Worker idle timeout reached. Shutting down.");
                    break;
                }

                try {
                    var response = receiveOne(tasksQueueUrl);

                    if (response.messages().isEmpty()) {
                        continue;
                    }

                    var message = response.messages().get(0);
                    _last_activity_time = System.currentTimeMillis();

                    try {
                        process_message(message, tasksQueueUrl, resultsQueueUrl);
                    } catch (Exception e) {
                        System.err.println("[ERROR][WORKER] Error processing message: " + e.getMessage());
                        e.printStackTrace();
                    }

                    deleteMessage(tasksQueueUrl, message.receiptHandle());

                } catch (Exception e) {
                    System.err.println("[ERROR][WORKER] Error receiving message: " + e.getMessage());
                }
            }

        } catch (Exception e) {
            System.err.println("[ERROR][WORKER] Worker error: " + e.getMessage());
            e.printStackTrace();
        } finally {
            s3.close();
            sqs.close();
            System.out.println("[INFO][WORKER] Worker shutdown complete.");
        }
    }

    /**
     * Processes a single task message from the worker-tasks-queue.
     * 
     * Expected message format: "{taskId}\t{analysisType}\t{fileUrl}"
     * 
     * Steps:
     * 1. Downloads text from the URL
     * 2. Performs the requested analysis (POS, CONST, or DEP)
     * 3. Uploads the result to S3
     * 4. Sends a completion message to the worker-results-queue
     * 
     * If an error occurs, uploads an error message to S3 and sends the error key
     * to the results queue instead.
     * 
     * @param message The SQS message containing the task details
     * @param tasks_queue_url URL of the tasks queue (for deleting the message)
     * @param results_queue_url URL of the results queue (for sending completion messages)
     */
    private void process_message(Message message,
            String tasks_queue_url,
            String results_queue_url) {
        String body = message.body();
        String[] parts = body.split("\t", 3);

        if (parts.length < 3) {
            System.err.println("[ERROR][WORKER] Invalid message format: " + body);
            return;
        }

        String taskId = parts[0];
        String analysisType = parts[1];
        String fileUrl = parts[2];

        System.out.println("[INFO][WORKER] Processing task: " + taskId + ", type: " + analysisType + ", url: " + fileUrl);

        try {
            StringBuilder result = new StringBuilder();
            int totalChars = 0;
            if (fileUrl.startsWith("s3://")) {
                // S3 streaming bulk process
                String bucket = fileUrl.split("/", 4)[2];
                String key = fileUrl.substring(fileUrl.indexOf(bucket) + bucket.length() + 1);
                GetObjectRequest request = GetObjectRequest.builder()
                        .bucket(bucket)
                        .key(key)
                        .build();
                try (ResponseInputStream<GetObjectResponse> s3in = s3.getObject(request);
                     BufferedReader reader = new BufferedReader(new InputStreamReader(s3in, StandardCharsets.UTF_8))) {
                    char[] buf = new char[1024 * 64]; // 64KB buffer
                    int n;
                    while ((n = reader.read(buf)) > 0) {
                        result.append(buf, 0, n);
                        totalChars += n;
                    }
                }
                System.out.println("[INFO][WORKER] Downloaded " + totalChars + " characters from S3 (bulk mode)");
            } else {
                // HTTP/HTTPS fallback
                String text = download_text(fileUrl);
                result.append(text);
                totalChars = text.length();
                System.out.println("[INFO][WORKER] Downloaded " + totalChars + " characters (HTTP mode)");
            }
            String processed = run_analysis(analysisType, result.toString());
            String outputKey = upload_result(taskId, analysisType, fileUrl, processed);
            String resultMsg = taskId + "\t" + analysisType + "\t" + fileUrl + "\t" + outputKey;
            sendMessage(results_queue_url, resultMsg);
            System.out.println("[INFO][WORKER] Task " + taskId + " completed successfully.");

        } catch (Exception e) {
            System.err.println("[ERROR][WORKER] Error processing task " + taskId + ": " + e.getMessage());
            e.printStackTrace();

            try {
                String errorKey = upload_error(taskId, analysisType, fileUrl, e.getMessage());
                String resultMsg = taskId + "\t" + analysisType + "\t" + fileUrl + "\t" + errorKey;
                sendMessage(results_queue_url, resultMsg);
            } catch (Exception ex) {
                System.err.println("[ERROR][WORKER] Failed to send error message: " + ex.getMessage());
            }
        }
    }

    /**
     * Downloads text content from a given URL using buffered streaming.
     * 
     * Uses a 10-second timeout for both connection and reading.
     * Reads the entire content line-by-line with no size limit.
     * 
     * @param url_string The URL to download text from
     * @return The complete text content from the URL
     * @throws Exception if the download fails or times out
     */
    private String download_text(String url_string) throws Exception {
        System.out.println("[INFO][WORKER] Downloading text from: " + url_string);

        URL url = new URL(url_string);
        URLConnection connection = url.openConnection();
        connection.setConnectTimeout(10000);
        connection.setReadTimeout(10000);

        StringBuilder content = new StringBuilder();

        try (BufferedReader reader = new BufferedReader(
                new InputStreamReader(connection.getInputStream(), StandardCharsets.UTF_8))) {
            
            String line;
            while ((line = reader.readLine()) != null) {
                content.append(line).append("\n");
            }
        }

        String text = content.toString();
        System.out.println("[INFO][WORKER] Downloaded " + text.length() + " characters");
        return text;
    }

    /**
     * Runs the requested NLP analysis on the given text.
     * 
     * Supported analysis types:
     * - POS: Part-of-Speech tagging
     * - CONSTITUENCY: Constituency parsing (phrase structure)
     * - DEPENDENCY: Dependency parsing (grammatical relations)
     * 
     * @param type Type of analysis (POS, CONSTITUENCY, or DEPENDENCY)
     * @param text The text to analyze
     * @return Analysis results as a string, or an error message if analysis fails
     */
    private String run_analysis(String type, String text) {
        StringBuilder result = new StringBuilder();

        try {
            switch (type.toUpperCase()) {
                case "POS":
                    result.append(analyzePOS(text));
                    break;
                case "CONSTITUENCY":
                    result.append(analyzeConstituency(text));
                    break;
                case "DEPENDENCY":
                    result.append(analyzeDependency(text));
                    break;
                default:
                    result.append("ERROR: Unknown analysis type: ").append(type);
            }
        } catch (Exception e) {
            result.append("ERROR: ").append(e.getMessage());
        }

        return result.toString();
    }

    /**
     * Performs Part-of-Speech (POS) tagging on the text.
     * 
     * Splits the text into sentences and parses each one to extract POS tags.
     * Processes up to 50 sentences to avoid excessive processing time.
     * 
     * Output format for each sentence:
     * word1/TAG1 word2/TAG2 word3/TAG3 ...
     * 
     * @param text The text to analyze
     * @return POS-tagged text, one sentence per line
     */
    private String analyzePOS(String text) {
        StringBuilder output = new StringBuilder();
        String[] sentences = text.split("[.!?]+");
        int count = 0;

        for (String sentence : sentences) {
            if (count >= 50)
                break;

            sentence = sentence.trim();
            if (sentence.isEmpty())
                continue;

            try {
                Tree parse = PARSER.parse(sentence);
                output.append(sentence).append("\n");
                output.append(parse.taggedYield()).append("\n\n");
                count++;
            } catch (Exception e) {
                output.append("Error: ").append(e.getMessage()).append("\n");
            }
        }
        return output.toString();
    }

    /**
     * Performs Constituency parsing (phrase structure analysis) on the text.
     * 
     * Splits the text into sentences and generates a constituency parse tree for each.
     * Processes up to 20 sentences to avoid excessive processing time.
     * 
     * Output format for each sentence:
     * {sentence}
     * {tree structure}
     * 
     * The tree shows the hierarchical phrase structure (NP, VP, S, etc.)
     * 
     * @param text The text to analyze
     * @return Constituency parse trees, one per sentence
     */
    private String analyzeConstituency(String text) {
        StringBuilder output = new StringBuilder();
        String[] sentences = text.split("[.!?]+");
        int count = 0;

        for (String sentence : sentences) {
            if (count >= 20)
                break;

            sentence = sentence.trim();
            if (sentence.isEmpty())
                continue;

            try {
                Tree parse = PARSER.parse(sentence);
                output.append(sentence).append("\n");
                output.append(parse.toString()).append("\n\n");
                count++;
            } catch (Exception e) {
                output.append("Error: ").append(e.getMessage()).append("\n");
            }
        }
        return output.toString();
    }

    /**
     * Performs Dependency parsing (grammatical relations analysis) on the text.
     * 
     * Splits the text into sentences and generates dependency relations for each.
     * Processes up to 30 sentences to avoid excessive processing time.
     * Uses GrammaticalStructureFactory to produce accurate typed dependencies.
     * 
     * Output format for each sentence:
     * {sentence}
     * {dependency relations}
     * 
     * Dependencies show grammatical relationships like subject, object, modifier, etc.
     * 
     * @param text The text to analyze
     * @return Dependency parse results, one per sentence
     */
    private String analyzeDependency(String text) {
        StringBuilder output = new StringBuilder();
        String[] sentences = text.split("[.!?]+");
        int count = 0;

        for (String sentence : sentences) {
            if (count >= 30)
                break;

            sentence = sentence.trim();
            if (sentence.isEmpty())
                continue;

            try {
                Tree parse = PARSER.parse(sentence);
                GrammaticalStructure gs = GSF.newGrammaticalStructure(parse);
                output.append(sentence).append("\n");
                output.append(gs.typedDependencies()).append("\n\n");
                count++;
            } catch (Exception e) {
                output.append("Error: ").append(e.getMessage()).append("\n");
            }
        }
        return output.toString();
    }

    /**
     * Uploads analysis results to S3.
     * 
     * Results are stored at: s3://{bucket}/results/{taskId}_{type}.txt
     * If the result exceeds 50KB, it is truncated with a note appended.
     * 
     * @param taskId Unique identifier for the task
     * @param type Analysis type (POS/CONSTITUENCY/DEPENDENCY)
     * @param url The input URL (for logging purposes, not used in key generation)
     * @param result The analysis result text
     * @return The S3 key where the result was uploaded, or an error message if upload fails
     */
    private String upload_result(String taskId, String type, String url, String result) {
        String outputKey = "results/" + taskId + "_" + type.toLowerCase() + ".txt";

        try {
            String limited = result;
            if (result.length() > 50000) {
                limited = result.substring(0, 50000) + "\n[Result truncated to 50KB]";
            }

            s3.putObject(
                    PutObjectRequest.builder()
                            .bucket(bucketName)
                            .key(outputKey)
                            .build(),
                    RequestBody.fromString(limited));

            System.out.println("[INFO][WORKER] Uploaded result to: " + outputKey);

        } catch (Exception e) {
            System.err.println("[ERROR][WORKER] Error uploading result: " + e.getMessage());
            return "ERROR: " + e.getMessage();
        }

        return outputKey;
    }

    /**
     * Uploads an error message to S3 when task processing fails.
     * 
     * Error messages are stored at: s3://{bucket}/errors/{taskId}_{type}_error.txt
     * 
     * @param taskId Unique identifier for the task
     * @param type Analysis type (POS/CONSTITUENCY/DEPENDENCY)
     * @param url The input URL that caused the error
     * @param err The error message
     * @return The S3 key where the error was uploaded
     */
    private String upload_error(String taskId, String type, String url, String err) {
        String errorKey = "errors/" + taskId + "_" + type.toLowerCase() + "_error.txt";

        try {
            String content = "Task ID: " + taskId + "\n"
                    + "Analysis Type: " + type + "\n"
                    + "URL: " + url + "\n"
                    + "Error: " + err;

            s3.putObject(
                    PutObjectRequest.builder()
                            .bucket(bucketName)
                            .key(errorKey)
                            .build(),
                    RequestBody.fromString(content));

            System.out.println("[INFO][WORKER] Uploaded error report to: " + errorKey);

        } catch (Exception e) {
            System.err.println("[ERROR][WORKER] Error uploading error report: " + e.getMessage());
            return "ERROR: Failed to upload error report";
        }

        return errorKey;
    }
}
