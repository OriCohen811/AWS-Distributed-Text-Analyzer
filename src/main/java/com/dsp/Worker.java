package com.dsp;

import software.amazon.awssdk.services.s3.model.*;
import software.amazon.awssdk.services.sqs.model.*;
import software.amazon.awssdk.core.sync.RequestBody;

import edu.stanford.nlp.parser.lexparser.LexicalizedParser;
import edu.stanford.nlp.trees.GrammaticalStructure;
import edu.stanford.nlp.trees.GrammaticalStructureFactory;
import edu.stanford.nlp.trees.PennTreebankLanguagePack;
import edu.stanford.nlp.trees.Tree;
import edu.stanford.nlp.trees.TypedDependency;

import java.net.URL;
import java.net.URLConnection;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Scanner;
import java.util.concurrent.atomic.AtomicBoolean;

public class Worker extends EC2Node {

    private LexicalizedParser _parser;
    private static GrammaticalStructureFactory GSF;

    private final AtomicBoolean _should_stop = new AtomicBoolean(false);
    private long _last_activity_time = System.currentTimeMillis();
    private static final long _IDLE_TIMEOUT = 300000;

    private String tasksQueueUrl;
    private String resultsQueueUrl;

    public static void main(String[] args) {
        new Worker().run();
    }

    public Worker() {
        super();
    }

    private void downloadAndLoadModel() {
        if(_parser==null){
            System.out.println("[INFO] Loading NLP model...");
            String model = "edu/stanford/nlp/models/lexparser/englishPCFG.ser.gz";
            _parser = LexicalizedParser.loadModel(model);
            GSF = (new PennTreebankLanguagePack()).grammaticalStructureFactory();
            System.out.println("[INFO] NLP model loaded.");
        }
        
    }

    public void run() {
        try {
            downloadAndLoadModel();

            tasksQueueUrl = sqs.getQueueUrl(b -> b.queueName("worker-tasks-queue")).queueUrl();
            resultsQueueUrl = sqs.getQueueUrl(b -> b.queueName("worker-results-queue")).queueUrl();

            System.out.println("[INFO] Worker started. Tasks queue: " + tasksQueueUrl);
            System.out.println("[INFO] Results queue: " + resultsQueueUrl);

            while (!_should_stop.get()) {
                long currentTime = System.currentTimeMillis();

                if (currentTime - _last_activity_time > _IDLE_TIMEOUT) {
                    System.out.println("[INFO] Worker idle timeout reached. Shutting down.");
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
                        System.err.println("[ERROR] Error processing message: " + e.getMessage());
                        e.printStackTrace();
                    }

                    deleteMessage(tasksQueueUrl, message.receiptHandle());

                } catch (Exception e) {
                    System.err.println("[ERROR] Error receiving message: " + e.getMessage());
                }
            }

        } catch (Exception e) {
            System.err.println("[ERROR] Worker error: " + e.getMessage());
            e.printStackTrace();
        } finally {
            s3.close();
            sqs.close();
            System.out.println("[INFO] Worker shutdown complete.");
        }
    }

    private void process_message(Message message,
            String tasks_queue_url,
            String results_queue_url) {
        String body = message.body();
        String[] parts = body.split("\t", 3);

        if (parts.length < 3) {
            System.err.println("[ERROR] Invalid message format: " + body);
            return;
        }

        String taskId = parts[0];
        String analysisType = parts[1];
        String fileUrl = parts[2];

        System.out.println("[INFO] Processing task: " + taskId + ", type: " + analysisType + ", url: " + fileUrl);

        try {
            String text = download_text(fileUrl);
            String result = run_analysis(analysisType, text);
            String outputKey = upload_result(taskId, analysisType, fileUrl, result);

            String resultMsg = taskId + "\t" + analysisType + "\t" + fileUrl + "\t" + outputKey;
            sendMessage(results_queue_url, resultMsg);

            System.out.println("[INFO] Task " + taskId + " completed successfully.");

        } catch (Exception e) {
            System.err.println("[ERROR] Error processing task " + taskId + ": " + e.getMessage());
            e.printStackTrace();

            try {
                String errorKey = upload_error(taskId, analysisType, fileUrl, e.getMessage());
                String resultMsg = taskId + "\t" + analysisType + "\t" + fileUrl + "\t" + errorKey;
                sendMessage(results_queue_url, resultMsg);
            } catch (Exception ex) {
                System.err.println("[ERROR] Failed to send error message: " + ex.getMessage());
            }
        }
    }

    private String download_text(String url_string) throws Exception {
        System.out.println("[INFO] Downloading text from: " + url_string);

        URL url = new URL(url_string);
        URLConnection connection = url.openConnection();
        connection.setConnectTimeout(10000);
        connection.setReadTimeout(10000);

        StringBuilder content = new StringBuilder();
        try (Scanner scanner = new Scanner(connection.getInputStream(), StandardCharsets.UTF_8)) {
            scanner.useDelimiter("\\A");
            if (scanner.hasNext())
                content.append(scanner.next());
        }

        String text = content.toString();
        if (text.length() > 100000) {
            text = text.substring(0, 100000);
            System.out.println("[INFO] Text truncated to 100KB");
        }

        System.out.println("[INFO] Downloaded " + text.length() + " characters");
        return text;
    }

    private String run_analysis(String type, String text) {
        StringBuilder result = new StringBuilder();
        System.out.println("[INFO] Start analysis");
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
                throw new IllegalArgumentException("Unknown analysis type: " + type);
        }
        System.out.println("[INFO] Analysis complete");
        return result.toString();
    }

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
                Tree parse = _parser.parse(sentence);
                output.append(sentence).append("\n");
                output.append(parse.taggedYield()).append("\n\n");
                count++;
            } catch (Exception e) {
                output.append("Error: ").append(e.getMessage()).append("\n");
            }
        }
        return output.toString();
    }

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
                Tree parse = _parser.parse(sentence);
                output.append(sentence).append("\n");
                output.append(parse.toString()).append("\n\n");
                count++;
            } catch (Exception e) {
                output.append("Error: ").append(e.getMessage()).append("\n");
            }
        }
        return output.toString();
    }

    private String analyzeDependency(String text) {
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
                Tree parse = _parser.parse(sentence);
                GrammaticalStructure gs = GSF.newGrammaticalStructure(parse);
                List<TypedDependency> tdl = gs.typedDependenciesCCprocessed();

                output.append(sentence).append("\n");
                for (TypedDependency td : tdl) {
                    output.append(td.toString()).append("\n");
                }
                output.append("\n");
                count++;
            } catch (Exception e) {
                output.append("Error: ").append(e.getMessage()).append("\n");
            }
        }
        return output.toString();
    }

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

            System.out.println("[INFO] Uploaded result to: " + outputKey);

        } catch (Exception e) {
            System.err.println("[ERROR] Error uploading result: " + e.getMessage());
            return "ERROR: " + e.getMessage();
        }

        return outputKey;
    }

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

            System.out.println("[INFO] Uploaded error report to: " + errorKey);

        } catch (Exception e) {
            System.err.println("[ERROR] Error uploading error report: " + e.getMessage());
            return "ERROR: Failed to upload error report";
        }

        return errorKey;
    }
}
