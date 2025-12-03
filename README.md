# 🚀 AWS-Distributed-Text-Analyzer  
*A Fully Distributed Text Analysis System Built on AWS*

## Overview

AWS-Distributed-Text-Analyzer is a distributed cloud system for large-scale text processing using the **Stanford NLP Parser**.  
The system dynamically launches worker nodes, handles failures gracefully, and processes multiple client requests in parallel.  
It supports three types of analysis:

- **POS** (Part-of-Speech tagging)  
- **Constituency parsing**  
- **Dependency parsing**

Results are uploaded to Amazon S3, and the Manager generates an HTML summary file linking all processed outputs.

---

## ✨ Features

- **Horizontal scalability** — Workers launched dynamically based on workload  
- **Fault tolerance** — Handles worker crashes, lost messages, stalled nodes  
- **Multi-client support** — Each client gets a separate response queue  
- **Fully asynchronous communication** — All via Amazon SQS  
- **Clear separation of concerns** — Client / Manager / Workers

---

## 🏗 System Architecture

The system consists of four main components:

### **LocalApplication** (Client)
- Uploads input file to S3  
- Ensures the Manager is active  
- Sends a new-task message  
- Polls a dedicated response queue  
- Downloads the final results  

### **Manager** (Coordinator)
- Splits input into subtasks  
- Launches EC2 worker nodes dynamically  
- Receives results from workers  
- Generates final HTML summaries  
- Manages worker lifecycle  
- Cleans up on termination  

### **Worker** (Processing Node)
- Single-threaded task processor  
- Downloads a text file from URL  
- Performs NLP analysis  
- Uploads result to S3  
- Sends completion message  

### **EC2Node** (Base Class)
- Shared S3 + SQS utilities  
- Used by Manager and Worker

---

## 🔁 Communication Flow (ASCII Diagram)

```
┌─────────────────┐
│ LocalApp Client │
└────────┬────────┘
         │ (1) Upload input file to S3
         │ (2) Send "new task" message
         ▼
┌─────────────────────────────────────┐
│         manager-input-queue         │
└────────┬────────────────────────────┘
         │ (3) Manager polls
         ▼
┌─────────────────────────────────────┐
│            MANAGER                  │
│  - Downloads input from S3          │
│  - Creates subtasks                 │
│  - Launches workers                 │
└────────┬────────────────────────────┘
         │ (4) Enqueue subtasks
         ▼
┌─────────────────────────────────────┐
│        worker-tasks-queue           │
└────────┬────────────────────────────┘
         │ (5) Workers poll
         ▼
┌─────────────────────────────────────┐
│         WORKERS (multiple)          │
│  - Download text from URL           │
│  - Perform NLP analysis             │
│  - Upload result to S3              │
└────────┬────────────────────────────┘
         │ (6) Send completion message
         ▼
┌─────────────────────────────────────┐
│       worker-results-queue          │
└────────┬────────────────────────────┘
         │ (7) Manager polls
         ▼
┌─────────────────────────────────────┐
│            MANAGER                  │
│  - Collects all results             │
│  - Generates HTML summary           │
│  - Uploads to S3                    │
└────────┬────────────────────────────┘
         │ (8) Send "DONE" message
         ▼
┌─────────────────────────────────────┐
│      response-{clientId}-queue      │
└────────┬────────────────────────────┘
         │ (9) Client polls
         ▼
┌─────────────────┐
│ LocalApp Client │
│ - Downloads HTML│
│ - Saves locally │
└─────────────────┘
```

---

## 🧰 Technologies Used

- **Java 17**  
- **AWS EC2** (Manager + Workers)  
- **AWS S3** (Input & output storage)  
- **AWS SQS** (Distributed messaging)  
- **IAM Instance Profiles** (No credentials in code)  
- **Stanford NLP Parser v3.6.0**  
- **Maven**  

---

## ⚙️ Building the Project

```bash
mvn clean package
```

---

## 🖥 AMI Setup (One-Time)

1. Launch an Amazon Linux 2 EC2 instance  
2. Install Java 17  
3. Upload `manager.jar` and `worker.jar` to `/opt/dsp-app/`  
4. Create an AMI from this instance  
5. Update the `AMI_ID` value inside `LocalApplication.java`  
6. Rebuild the client JAR

---

## ▶️ Running the Application

```bash
java -jar local-application.jar input.txt output.html n [terminate]
```

### Parameters

- **input.txt** — A text file where each line contains: ANALYSIS_TYPE<TAB>URL. Example: POS    https://example.com/text.txt
- **output.html** — Path where the generated HTML summary will be saved.
- **n** — Files-per-worker ratio. Determines how many workers the Manager launches: RequiredWorkers = ceil(totalTasks / n)
- **terminate** (optional) —  If provided, the LocalApplication instructs the Manager to shut down after completing all tasks.

---
## 📄 Example Input File

Each line contains:

ANALYSIS_TYPE <TAB> URL

Example:
```
POS    https://www.gutenberg.org/files/1659/1659-0.txt
CONSTITUENCY    https://example.com/text2.txt
DEPENDENCY      https://example.com/text3.txt
```
## 📄 Example HTML Output

```html
POS: <a href="input_url">input_url</a> <a href="s3_output_url">s3_output_url</a><br>
DEPENDENCY: <a href="input_url">input_url</a> ERROR: Timeout<br>
```
---

## 🧠 Design Highlights

- **Multithreaded Manager** using executor pools  
- **Single-threaded Workers** for CPU-bound analysis  
- **Dynamic Worker Scaling**
  RequiredWorkers = ceil(totalTasks / n)

- **Fault-Tolerant Queues**
  - SQS visibility timeout returns unprocessed tasks
  - Idempotent message handling

- **Automatic Cleanup**
  - Temporary response queues deleted
  - Workers terminated after job completion

- **Fully Asynchronous Architecture**
  - All communication via SQS queues

## 📊 Example Configuration

- **AMI:** ami-0dedd979fbd966072  
- **Instance Type:** t3.micro  
- **Region:** us-east-1  
- **n Value:** 3  
- **Runtime on sample input:** ~75 minutes

## 👤 Authors

- **Ori Cohen**  
- **Ben Kapon**
