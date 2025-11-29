package com.dsp;

import software.amazon.awssdk.services.ec2.Ec2Client;
import software.amazon.awssdk.services.ec2.model.*;
import software.amazon.awssdk.services.ec2.model.Tag;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.*;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.*;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.regions.Region;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Base64;
import java.util.UUID;

public class LocalApplication {
    private static final String _BUCKET_NAME = "ddsp-text-analysis-bucket-ori-ben";
    private static final String _MANAGER_QUEUE = "manager-input-queue";
    private static final String _AMI_ID = "ami-0be28ad97137a8e78";

    Region region = Region.US_EAST_1;

    private final S3Client _s3;
    private final SqsClient _sqs;
    private final Ec2Client _ec2;
    private final String _client_id;

    public LocalApplication() {
        System.out.println("[INFO] Initializing AWS clients...");
        this._s3 = S3Client.builder().region(region).build();
        this._sqs = SqsClient.builder().region(region).build();
        this._ec2 = Ec2Client.builder().region(region).build();
        this._client_id = UUID.randomUUID().toString();
        System.out.println("[INFO] Initialization complete.");
    }

    public static void main(String[] args) {
        if (args.length < 3) {
            System.err.println("[ERROR] Usage: java LocalApplication inputFile outputFile n [terminate]");
            return;
        }

        new LocalApplication().run(
                args[0], args[1], Integer.parseInt(args[2]),
                args.length > 3 && args[3].equals("terminate"));
    }

    public void run(String input_file, String output_file, int n, boolean terminate) {
        String response_queue_url = null;
        String manager_url = null;

        try {
            System.out.println("[INFO] Checking bucket status...");
            create_bucket_if_not_exists();
            System.out.println("[INFO] Uploading NLP model...");

            System.out.println("[INFO] Checking if Manager EC2 instance is already running...");
            if (!is_manager_running()) {
                System.out.println("[INFO] Manager not running. Launching new instance...");
                start_manager();
                System.out.println("[INFO] Waiting for Manager to boot...");
                Thread.sleep(30000);
            } else {
                System.out.println("[INFO] Manager instance already running.");
            }

            System.out.println("[INFO] Ensuring Manager queue exists...");
            manager_url = create_queue(_MANAGER_QUEUE);

            System.out.println("[INFO] Uploading input file to S3: " + input_file);
            String input_key = upload_file(input_file);

            String response_queue_name = "response-" + _client_id;
            System.out.println("[INFO] Creating response queue: " + response_queue_name);
            response_queue_url = create_queue(response_queue_name);

            String msg = "new task\t" +
                    input_key + "\t" +
                    n + "\t" +
                    response_queue_name;

            System.out.println("[INFO] Sending new task message to Manager...");
            send_message(manager_url, msg);

            System.out.println("[INFO] Waiting for task completion...");
            String summary_key = wait_for_completion(response_queue_url);

            System.out.println("[INFO] Downloading result summary...");
            download_file(summary_key, output_file);

            if (terminate) {
                System.out.println("[INFO] Sending terminate signal to Manager...");
                send_message(manager_url, "terminate");
                Thread.sleep(1000);
            }

        } catch (Exception e) {
            System.err.println("[ERROR] LocalApp exception: " + e.getMessage());
            e.printStackTrace();
        } finally {
            if (response_queue_url != null) {
                System.out.println("[INFO] Deleting response queue...");
                try {
                    _sqs.deleteQueue(DeleteQueueRequest.builder()
                            .queueUrl(response_queue_url)
                            .build());
                    System.out.println("[INFO] Response queue deleted");
                } catch (Exception ignored) {
                    System.out.println("[WARN] Failed to delete response queue (ignored)");
                }
            }

            System.out.println("[INFO] Shutting down AWS clients...");
            try {
                _s3.close();
                _sqs.close();
                _ec2.close();
                System.out.println("[INFO] Clients closed.");
            } catch (Exception ignored) {
                System.out.println("[WARN] Error closing AWS clients (ignored)");
            }
        }
    }

    private void create_bucket_if_not_exists() {
        try {
            _s3.headBucket(HeadBucketRequest.builder().bucket(_BUCKET_NAME).build());
            System.out.println("[INFO] Bucket already exists: " + _BUCKET_NAME);
        } catch (NoSuchBucketException e) {
            System.out.println("[INFO] Bucket does not exist. Creating bucket: " + _BUCKET_NAME);
            _s3.createBucket(CreateBucketRequest.builder().bucket(_BUCKET_NAME).build());
            System.out.println("[INFO] Bucket created successfully.");
        }
    }

    private boolean is_manager_running() {
        System.out.println("[INFO] Checking EC2 instances with tag Role=Manager...");
        DescribeInstancesResponse r = _ec2.describeInstances(
                DescribeInstancesRequest.builder()
                        .filters(
                                Filter.builder().name("tag:Role").values("Manager").build(),
                                Filter.builder().name("instance-state-name").values("running").build())
                        .build());

        boolean running = !r.reservations().isEmpty();
        System.out.println("[INFO] Manager running: " + running);
        return running;
    }

    private void start_manager() {
        System.out.println("[INFO] Starting new Manager EC2 instance...");

        String user_data = Base64.getEncoder().encodeToString(
                ("#!/bin/bash\ncd /opt/dsp-app\njava -cp manager.jar com.dsp.Manager " + _AMI_ID + "\n").getBytes());

        RunInstancesRequest req = RunInstancesRequest.builder()
                .imageId(_AMI_ID)
                .instanceType(InstanceType.T2_MICRO)
                .minCount(1)
                .maxCount(1)
                .userData(user_data)
                .iamInstanceProfile(IamInstanceProfileSpecification.builder()
                        .name("LabInstanceProfile")
                        .build())
                .tagSpecifications(TagSpecification.builder()
                        .resourceType(ResourceType.INSTANCE)
                        .tags(Tag.builder().key("Role").value("Manager").build())
                        .build())
                .build();

        RunInstancesResponse resp = _ec2.runInstances(req);

        if (resp.instances().isEmpty()) {
            throw new RuntimeException("[ERROR] Failed to start Manager instance.");
        }

        System.out.println("[INFO] Manager EC2 instance launched successfully.");
    }

    private String upload_file(String path) {
        Path filePath = Paths.get(path);
        String fileName = filePath.getFileName().toString();

        String key = fileName.equals("englishPCFG.ser.gz")
                ? "models/" + fileName
                : fileName;

        System.out.println("[INFO] Uploading file to S3: " + key);

        _s3.putObject(
                PutObjectRequest.builder()
                        .bucket(_BUCKET_NAME)
                        .key(key)
                        .build(),
                RequestBody.fromFile(filePath));

        System.out.println("[INFO] Upload completed: " + key);

        return key;
    }

    private String create_queue(String name) {
        System.out.println("[INFO] Creating SQS queue: " + name);

        CreateQueueResponse resp = _sqs.createQueue(
                CreateQueueRequest.builder().queueName(name).build());

        System.out.println("[INFO] Queue created: " + resp.queueUrl());
        return resp.queueUrl();
    }

    private void send_message(String queue_url, String msg) {
        System.out.println("[INFO] Sending message to queue: " + queue_url);

        _sqs.sendMessage(
                SendMessageRequest.builder()
                        .queueUrl(queue_url)
                        .messageBody(msg)
                        .build());

        System.out.println("[INFO] Message sent.");
    }

    private String wait_for_completion(String queue_url) {
        System.out.println("[INFO] Waiting for DONE message...");

        while (true) {
            ReceiveMessageResponse req = _sqs.receiveMessage(
                    ReceiveMessageRequest.builder()
                            .queueUrl(queue_url)
                            .waitTimeSeconds(20)
                            .maxNumberOfMessages(1)
                            .visibilityTimeout(60)
                            .build());

            if (req.messages().isEmpty()) {
                System.out.println("[INFO] No message yet... polling again...");
                continue;
            }

            Message msg = req.messages().get(0);
            String body = msg.body();

            System.out.println("[INFO] Received message: " + body);

            String[] parts = body.split("\t", 2);
            if (parts.length < 2) {
                System.out.println("[WARN] Malformed message, ignoring.");
                continue;
            }

            if (parts[0].equals("DONE")) {
                String key = parts[1];
                System.out.println("[INFO] Task completed. Summary key: " + key);
                delete_message(queue_url, msg.receiptHandle());
                return key;
            }
        }
    }

    private void delete_message(String queue, String handle) {
        System.out.println("[INFO] Deleting message from queue...");
        _sqs.deleteMessage(DeleteMessageRequest.builder()
                .queueUrl(queue)
                .receiptHandle(handle)
                .build());
        System.out.println("[INFO] Message deleted.");
    }

    private void download_file(String key, String output_path) {
        Path path = Paths.get(output_path);

        try {
            if (Files.deleteIfExists(path)) {
                System.out.println("[INFO] Old file deleted: " + output_path);
            }
        } catch (Exception e) {
            System.out.println("[WARN] Failed to delete old file: " + e.getMessage());
        }

        try {
            _s3.getObject(
                    GetObjectRequest.builder()
                            .bucket(_BUCKET_NAME)
                            .key(key)
                            .build(),
                    path);
            System.out.println("[INFO] Download complete: " + output_path);
        } catch (Exception e) {
            System.out.println("[ERROR] Download failed: " + e.getMessage());
        }
    }

}
