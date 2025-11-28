package com.dsp;

import software.amazon.awssdk.services.ec2.Ec2Client;
import software.amazon.awssdk.services.ec2.model.*;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.sqs.model.Message;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageResponse;

import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;

public class Manager extends EC2Node {

    private static String AMI_ID;

    private static final String MANAGER_INPUT_QUEUE = "manager-input-queue";
    private static final String WORKER_TASKS_QUEUE = "worker-tasks-queue";
    private static final String WORKER_RESULTS_QUEUE = "worker-results-queue";

    private static final int MAX_WORKERS = 19;

    private final Ec2Client ec2 = Ec2Client.builder().region(region).build();

    private final Map<String, TaskInfo> activeTasks = new ConcurrentHashMap<>();
    private final Map<String, Integer> workerRequirements = new ConcurrentHashMap<>();
    private final AtomicInteger activeWorkers = new AtomicInteger(0);
    private final Set<String> launchedWorkers = ConcurrentHashMap.newKeySet();

    private final ExecutorService executor = Executors.newCachedThreadPool();
    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();

    private final Set<String> activeClients = ConcurrentHashMap.newKeySet();

    private final AtomicBoolean acceptingNewTasks = new AtomicBoolean(true);

    private final AtomicBoolean shutdown = new AtomicBoolean(false);

    private Thread clientListener = null;
    private Thread workerResultListener = null;

    private String managerQueueUrl;
    private String workerTasksQueueUrl;
    private String workerResultsQueueUrl;

    public static void main(String[] args) {
        if (args.length < 1) {
            System.err.println("[ERROR] AMI_ID argument required");
            System.err.println("[ERROR] Usage: java Manager <ami-id>");
            System.exit(1);
        }
        AMI_ID = args[0];
        System.out.println("[INFO] Manager starting with Worker AMI: " + AMI_ID);
        new Manager().run();
    }

    @Override
    public void run() {
        initialize();

        this.clientListener = new Thread(() -> listenForClientRequests(), "ClientListener");
        clientListener.start();

        this.workerResultListener = new Thread(() -> listenForWorkerResults(), "WorkerResultListener");
        workerResultListener.start();

        while (!shouldTerminate()) {
            try {
                Thread.sleep(3000);

                if (!acceptingNewTasks.get() && activeTasks.isEmpty() && activeClients.isEmpty()) {
                    System.out.println("[INFO] All tasks completed and no clients waiting. Initiating shutdown.");
                    shutdown.set(true);
                }

                if (!acceptingNewTasks.get()) {
                    System.out.println("[INFO] Shutdown in progress - Active tasks: "
                            + activeTasks.size() + ", Active clients: " + activeClients.size());
                }

            } catch (InterruptedException ignored) {
            }
        }

        if (workerResultListener != null)
            workerResultListener.interrupt();

        shutdownManager();

        try {
            clientListener.join(30000);
            workerResultListener.join(30000);
        } catch (InterruptedException ignored) {
        }
    }

    private void initialize() {
        managerQueueUrl = sqs.createQueue(b -> b.queueName(MANAGER_INPUT_QUEUE)).queueUrl();
        workerTasksQueueUrl = sqs.createQueue(b -> b.queueName(WORKER_TASKS_QUEUE)).queueUrl();
        workerResultsQueueUrl = sqs.createQueue(b -> b.queueName(WORKER_RESULTS_QUEUE)).queueUrl();

        System.out.println("[INFO] Manager initialized.");
        System.out.println("[INFO] Manager queue: " + managerQueueUrl);
        System.out.println("[INFO] Worker tasks queue: " + workerTasksQueueUrl);
        System.out.println("[INFO] Worker results queue: " + workerResultsQueueUrl);
    }

    private void listenForClientRequests() {
        while (!shouldTerminate()) {
            try {
                ReceiveMessageResponse response = receiveOne(managerQueueUrl);
                if (response.messages().isEmpty()) {
                    continue;
                }

                System.out.println("[INFO] Received message from client.");

                Message msg = response.messages().get(0);
                String body = msg.body();

                System.out.println("[INFO] Message body: " + body);

                if (body.equals("terminate")) {
                    acceptingNewTasks.set(false);
                    System.out.println("[INFO] Received terminate signal. No more tasks will be accepted.");
                    deleteMessage(managerQueueUrl, msg.receiptHandle());
                    break;

                } else if (acceptingNewTasks.get()) {
                    System.out.println("[INFO] Processing new task from client...");
                    executor.submit(() -> {
                        try {
                            handleClientMessage(body);
                        } catch (Exception e) {
                            System.err.println("[ERROR] Error handling client message: " + e.getMessage());
                            e.printStackTrace();
                        }
                    });

                    deleteMessage(managerQueueUrl, msg.receiptHandle());

                } else {
                    System.out.println("[INFO] Ignoring task message (shutdown in progress): " + body);
                    deleteMessage(managerQueueUrl, msg.receiptHandle());
                }

            } catch (Exception e) {
                System.err.println("[ERROR] Error in listenForClientRequests: " + e.getMessage());
                e.printStackTrace();
            }
        }

        System.out.println("[INFO] Client listener thread exiting.");
    }

    private void handleClientMessage(String msgBody) {
        String[] parts = msgBody.split("\t", 4);
        if (parts.length < 4) {
            System.err.println("[ERROR] Invalid message format: " + msgBody);
            return;
        }

        if (!parts[0].equals("new task")) {
            System.err.println("[ERROR] Unknown message type: " + parts[0]);
            return;
        }

        String inputKey = parts[1];
        int n = Integer.parseInt(parts[2]);
        String responseQueueName = parts[3];

        String taskId = UUID.randomUUID().toString();
        System.out.println("[INFO] Received new task: " + taskId + " from input file: " + inputKey);

        activeClients.add(responseQueueName);

        try {
            Path tempFile = Files.createTempFile("input-", ".txt");
            Files.delete(tempFile);

            try {
                s3.getObject(
                        GetObjectRequest.builder()
                                .bucket(bucketName)
                                .key(inputKey)
                                .build(),
                        tempFile);

                List<String> lines = Files.readAllLines(tempFile);
                List<String[]> subtasks = new ArrayList<>();

                for (String line : lines) {
                    if (!line.trim().isEmpty()) {
                        String[] components = line.split("\t", 2);
                        if (components.length == 2) {
                            subtasks.add(components);
                        }
                    }
                }

                if (subtasks.isEmpty()) {
                    System.err.println("[ERROR] No valid tasks in input file: " + inputKey);
                    activeClients.remove(responseQueueName);
                    String responseQueueUrl = sqs.getQueueUrl(b -> b.queueName(responseQueueName)).queueUrl();
                    sendMessage(responseQueueUrl, "ERROR\tNo valid tasks in input file");
                    return;
                }

                TaskInfo task = new TaskInfo(taskId, subtasks.size(), responseQueueName);
                activeTasks.put(taskId, task);
                workerRequirements.put(taskId,
                        Math.max(1, (subtasks.size() + n - 1) / n));

                enqueueWorkerSubtasks(taskId, subtasks);
                launchWorkersIfNeeded(taskId, workerRequirements.get(taskId));

            } finally {
                try {
                    Files.delete(tempFile);
                } catch (Exception ignored) {
                }
            }

        } catch (Exception e) {
            System.err.println("[ERROR] Error handling client message: " + e.getMessage());
            e.printStackTrace();
            activeClients.remove(responseQueueName);
            activeTasks.remove(taskId);
            workerRequirements.remove(taskId);
        }
    }

    private void launchWorkersIfNeeded(String taskId, int requiredWorkers) {
        int currentWorkers = activeWorkers.get();
        int workersToLaunch = Math.max(0,
                Math.min(requiredWorkers - currentWorkers, MAX_WORKERS - currentWorkers));

        if (workersToLaunch <= 0) {
            System.out.println("[INFO] No new workers needed. Current: "
                    + currentWorkers + ", Required: " + requiredWorkers);
            return;
        }

        System.out.println("[INFO] Launching " + workersToLaunch + " workers for task " + taskId);

        String userData = Base64.getEncoder().encodeToString(
                ("#!/bin/bash\ncd /opt/dsp-app\njava -cp worker.jar com.dsp.Worker\n").getBytes());

        int successfulLaunches = 0;

        for (int i = 0; i < workersToLaunch; i++) {
            try {
                RunInstancesRequest req = RunInstancesRequest.builder()
                        .imageId(AMI_ID)
                        .instanceType(InstanceType.T2_MICRO)
                        .minCount(1)
                        .maxCount(1)
                        .userData(userData)
                        .iamInstanceProfile(IamInstanceProfileSpecification.builder()
                                .name("LabInstanceProfile").build())
                        .tagSpecifications(TagSpecification.builder()
                                .resourceType(ResourceType.INSTANCE)
                                .tags(Tag.builder().key("Role").value("Worker").build())
                                .build())
                        .build();

                RunInstancesResponse resp = ec2.runInstances(req);

                if (!resp.instances().isEmpty()) {
                    String instanceId = resp.instances().get(0).instanceId();
                    launchedWorkers.add(instanceId);
                    activeWorkers.incrementAndGet();
                    successfulLaunches++;
                    System.out.println("[INFO] Launched worker instance: " + instanceId);
                } else {
                    System.err.println("[ERROR] Failed to launch worker instance: empty response");
                }

            } catch (Exception e) {
                System.err.println("[ERROR] Error launching worker: " + e.getMessage());
            }
        }

        if (successfulLaunches > 0) {
            System.out.println("[INFO] Successfully launched " + successfulLaunches
                    + " out of " + workersToLaunch + " workers");
        }
    }

    private void enqueueWorkerSubtasks(String taskId, List<String[]> subtasks) {
        for (String[] subtask : subtasks) {
            String message = taskId + "\t" + subtask[0] + "\t" + subtask[1];
            sendMessage(workerTasksQueueUrl, message);
        }
        System.out.println("[INFO] Enqueued " + subtasks.size()
                + " subtasks for task " + taskId);
    }

    private void listenForWorkerResults() {
        try {
            while (!shouldTerminate()) {
                var response = receiveOne(workerResultsQueueUrl);
                if (response.messages().isEmpty())
                    continue;

                var msg = response.messages().get(0);
                String body = msg.body();

                executor.submit(() -> {
                    try {
                        String[] parts = body.split("\t", 4);
                        if (parts.length >= 4) {
                            recordWorkerResult(parts[0], parts[1], parts[2], parts[3]);
                        }
                    } catch (Exception e) {
                        System.err.println("[ERROR] Error processing worker result: " + e.getMessage());
                    }
                });

                deleteMessage(workerResultsQueueUrl, msg.receiptHandle());
            }

        } catch (Exception e) {
            if (!shouldTerminate()) {
                System.err.println("[ERROR] Error in listenForWorkerResults: " + e.getMessage());
            }
        }

        System.out.println("[INFO] Worker result listener thread exiting.");
    }

    private void recordWorkerResult(String taskId, String analysisType, String inputUrl, String outputKey) {
        TaskInfo task = activeTasks.get(taskId);

        if (task != null) {
            synchronized (task) {
                task.addResult(analysisType, inputUrl, outputKey);
                System.out.println("[INFO] Recorded result for task " + taskId
                        + ": " + inputUrl + " -> " + outputKey);

                if (task.isComplete())
                    finalizeTask(task);
            }
        } else {
            System.err.println("[ERROR] Result received for unknown task "
                    + taskId + ". Ignoring: " + outputKey);
        }
    }

    private void finalizeTask(TaskInfo task) {
        System.out.println("[INFO] Finalizing task: " + task.taskId);

        try {
            String summaryKey = generateSummaryFile(task);

            try {
                String responseQueueUrl = sqs.getQueueUrl(
                        b -> b.queueName(task.responseQueue)).queueUrl();
                sendMessage(responseQueueUrl, "DONE\t" + summaryKey);
                System.out.println("[INFO] Task completion message sent to client: " + task.responseQueue);

            } catch (Exception e) {
                System.err.println("[ERROR] Error sending completion message to client "
                        + task.responseQueue + ": " + e.getMessage());
            }

            activeTasks.remove(task.taskId);
            workerRequirements.remove(task.taskId);
            activeClients.remove(task.responseQueue);

            System.out.println("[INFO] Task " + task.taskId
                    + " finalized with summary: " + summaryKey);

        } catch (Exception e) {
            System.err.println("[ERROR] Error finalizing task "
                    + task.taskId + ": " + e.getMessage());
            e.printStackTrace();

            activeTasks.remove(task.taskId);
            workerRequirements.remove(task.taskId);
            activeClients.remove(task.responseQueue);
        }
    }

    private String generateSummaryFile(TaskInfo task) {
        StringBuilder html = new StringBuilder();

        html.append("<html><body>\n");

        for (SubTaskResult result : task.getResults()) {
            String inputUrl = result.inputUrl;
            String outputUrl = "https://s3.amazonaws.com/" + bucketName + "/" + result.outputKey;

            html.append(result.analysisType).append(": ")
                    .append("<a href=\"").append(inputUrl).append("\">").append(inputUrl).append("</a> ")
                    .append("<a href=\"").append(outputUrl).append("\">").append(outputUrl).append("</a>")
                    .append("<br>\n");
        }

        html.append("</body></html>");

        String summaryKey = "summary/" + task.taskId + ".html";

        try {
            s3.putObject(
                    software.amazon.awssdk.services.s3.model.PutObjectRequest.builder()
                            .bucket(bucketName)
                            .key(summaryKey)
                            .contentType("text/html")
                            .build(),
                    software.amazon.awssdk.core.sync.RequestBody.fromString(html.toString()));

        } catch (Exception e) {
            System.err.println("[ERROR] Error uploading summary file: " + e.getMessage());
        }

        return summaryKey;
    }

    private boolean shouldTerminate() {
        return shutdown.get();
    }

    private void terminateAllWorkers() {
        if (launchedWorkers.isEmpty()) {
            System.out.println("[INFO] No workers to terminate.");
            activeWorkers.set(0);
            return;
        }

        System.out.println("[INFO] Terminating " + launchedWorkers.size() + " workers...");
        System.out.println("[INFO] Worker instances: " + launchedWorkers);

        try {
            ec2.terminateInstances(TerminateInstancesRequest.builder()
                    .instanceIds(launchedWorkers).build());

            System.out.println("[INFO] Termination request sent to "
                    + launchedWorkers.size() + " workers");

            launchedWorkers.clear();
            activeWorkers.set(0);

        } catch (Exception e) {
            System.err.println("[ERROR] Error terminating workers: " + e.getMessage());
            e.printStackTrace();
            launchedWorkers.clear();
            activeWorkers.set(0);
        }
    }

    private void shutdownManager() {
        System.out.println("[INFO] Shutting down Manager...");

        long timeout = System.currentTimeMillis() + 300000;
        while (!activeTasks.isEmpty() && System.currentTimeMillis() < timeout) {
            System.out.println("[INFO] Waiting for " + activeTasks.size() + " active tasks to complete...");
            try {
                Thread.sleep(5000);
            } catch (InterruptedException ignored) {
            }
        }

        if (!activeTasks.isEmpty()) {
            System.err.println("[ERROR] " + activeTasks.size()
                    + " tasks still active after timeout!");
        }

        terminateAllWorkers();

        System.out.println("[INFO] Shutting down executor services...");
        executor.shutdown();
        scheduler.shutdown();

        try {
            if (!executor.awaitTermination(30, TimeUnit.SECONDS)) {
                System.out.println("[INFO] Executor did not shut down cleanly. Forcing shutdown...");
                executor.shutdownNow();
            }
            if (!scheduler.awaitTermination(30, TimeUnit.SECONDS)) {
                System.out.println("[INFO] Scheduler did not shut down cleanly. Forcing shutdown...");
                scheduler.shutdownNow();
            }

        } catch (InterruptedException e) {
            executor.shutdownNow();
            scheduler.shutdownNow();
        }

        System.out.println("[INFO] Closing AWS clients...");
        try {
            s3.close();
            sqs.close();
            ec2.close();
        } catch (Exception e) {
            System.err.println("[ERROR] Error closing AWS clients: " + e.getMessage());
        }

        System.out.println("[INFO] Manager logic shutdown complete.");

        try {
            String instanceId = software.amazon.awssdk.regions.internal.util.EC2MetadataUtils.getInstanceId();
            System.out.println("[INFO] Terminating Manager instance: " + instanceId);

            Ec2Client ec2Local = Ec2Client.builder().region(region).build();
            ec2Local.terminateInstances(TerminateInstancesRequest.builder()
                    .instanceIds(instanceId).build());
            ec2Local.close();

            System.out.println("[INFO] Termination request sent for Manager instance.");

        } catch (Exception e) {
            System.err.println("[ERROR] Failed to self-terminate Manager instance: " + e.getMessage());
            e.printStackTrace();
        }

        System.out.println("[INFO] Manager shutdown complete.");
    }

    private static class TaskInfo {
        final String taskId;
        final int totalSubtasks;
        final String responseQueue;
        final List<SubTaskResult> results = Collections.synchronizedList(new ArrayList<>());

        TaskInfo(String id, int total, String resp) {
            this.taskId = id;
            this.totalSubtasks = total;
            this.responseQueue = resp;
        }

        void addResult(String type, String inputUrl, String outputKey) {
            results.add(new SubTaskResult(type, inputUrl, outputKey));
        }

        boolean isComplete() {
            return results.size() >= totalSubtasks;
        }

        List<SubTaskResult> getResults() {
            return new ArrayList<>(results);
        }
    }

    private static class SubTaskResult {
        final String analysisType;
        final String inputUrl;
        final String outputKey;

        SubTaskResult(String t, String u, String k) {
            this.analysisType = t;
            this.inputUrl = u;
            this.outputKey = k;
        }
    }
}
