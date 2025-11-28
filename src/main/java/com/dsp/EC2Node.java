package com.dsp;

import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.*;

public abstract class EC2Node {

    protected final Region region = Region.US_EAST_1;
    protected final S3Client s3;
    protected final SqsClient sqs;

    protected final String bucketName = "ddsp-text-analysis-bucket-ori-ben";

    public EC2Node() {
        this.s3 = S3Client.builder().region(region).build();
        this.sqs = SqsClient.builder().region(region).build();
    }

    protected String createQueue(String name) {
        CreateQueueRequest req = CreateQueueRequest.builder()
                .queueName(name)
                .build();

        return sqs.createQueue(req).queueUrl();
    }

    protected void sendMessage(String queueUrl, String body) {
        sqs.sendMessage(SendMessageRequest.builder()
                .queueUrl(queueUrl)
                .messageBody(body)
                .build());
    }

    protected ReceiveMessageResponse receiveOne(String queueUrl) {
        return sqs.receiveMessage(
                ReceiveMessageRequest.builder()
                        .queueUrl(queueUrl)
                        .maxNumberOfMessages(1)
                        .waitTimeSeconds(20)
                        .visibilityTimeout(60)
                        .build());
    }

    protected void deleteMessage(String queueUrl, String receiptHandle) {
        sqs.deleteMessage(DeleteMessageRequest.builder()
                .queueUrl(queueUrl)
                .receiptHandle(receiptHandle)
                .build());
    }

    public abstract void run();
}
