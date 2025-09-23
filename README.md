# Assignment 2: Document Similarity using MapReduce

**Name:**   Mitali Yadav

**Student ID:**  801453849

## Approach and Implementation

To correctly calculate Jaccard Similarity, a two-job MapReduce pipeline was implemented. A single MapReduce job is insufficient because the Reducer needs information about the total unique word count of each document, which it cannot calculate on its own while simultaneously counting word intersections.

Job 1 (Document Size Calculator): The first job processes the input documents to count the number of unique words in each one. Its output is a simple file where each line contains a DocumentID and its corresponding unique word count. This job creates the prerequisite data needed for the main calculation.

Job 2 (Jaccard Similarity Calculator): The second job performs the main similarity calculation. It uses Hadoop's Distributed Cache to make the output file from Job 1 available to all Reducer tasks. This allows the Reducer to look up the document sizes it needs to complete the Jaccard Similarity formula. The final, formatted output is produced by this second job.

This two-step approach is a standard and efficient pattern for solving complex data dependency problems in MapReduce.

### Mapper Design

The DocumentSimilarityMapper class is responsible for creating an inverted index. This is a fundamental step that maps words to the documents in which they appear.

Input Key-Value Pair: The Mapper receives a line from the input file. The key is the line offset (which is ignored), and the value is a Text object containing the document's content (e.g., "Doc1 this is a sample document").

Logic: For each input line, the Mapper first isolates the DocumentID from the text content. It then processes the content by converting it to lowercase, removing punctuation, and splitting it into individual words. To ensure each word is counted only once per document, it uses a HashSet to find the set of unique words.

Output Key-Value Pair: The Mapper iterates through the set of unique words. For each word, it emits the word as the key and the DocumentID as the value (e.g., (word, DocID)). This output is then passed to the shuffle and sort phase.

### Reducer Design

The DocumentSimilarityReducer class calculates the final Jaccard Similarity score for all document pairs that share common words.

Input Key-Value Pair: After the shuffle and sort phase, the Reducer receives a key and a list of values. The key is a word, and the list contains all the DocumentIDs in which that word appeared (e.g., (word, [DocID1, DocID2, ...])).

Logic:

Setup Phase: Before processing any records, the setup() method runs once. It opens and reads the document size file that was placed in the Distributed Cache by the Driver. It stores these sizes (e.g., Doc1 -> 50, Doc2 -> 75) in a HashMap for fast lookup.

Reduce Phase: For each incoming word, the Reducer generates all unique pairs of DocumentIDs from the input list. For each pair (e.g., (Doc1, Doc2)), it increments a counter in another HashMap to track the number of common words (the intersection size).

Cleanup Phase: After all words have been processed, the cleanup() method runs once. It iterates through the map of document pairs and their intersection counts. For each pair, it looks up their total sizes from the map created in the setup phase, calculates the union size (|A| + |B| - |A ∩ B|), and computes the final Jaccard Similarity.

Final Output: The Reducer formats the final result as a string: "<document1>, <document2>, Similarity: <similarity>". This formatted string is emitted as the output key, with an empty Text object as the value.

### Overall Data Flow

The data flow follows the standard MapReduce pattern, enhanced by the two-job pipeline.

Input: The process begins with text files in HDFS, where each line represents a document.

Job 1 - Mapper: The DocSizeMapper reads each document, finds all unique words, and emits (DocID, word) pairs.

Job 1 - Reducer: The DocSizeReducer receives (DocID, [word1, word2...]) and simply counts the number of words to produce the document size. It writes this result (DocID \t size) to a temporary file in HDFS.

Job 2 - Mapper: The DocumentSimilarityMapper re-reads the original input files. It emits (word, DocID) pairs, creating an inverted index.

Shuffle and Sort: The framework collects and groups the output from the mappers. It sorts the keys so that each Reducer receives a unique word and a complete list of all document IDs that contain that word.

Job 2 - Reducer: The DocumentSimilarityReducer receives the grouped (word, [DocID list]) data. It uses this to calculate intersection sizes for document pairs. Using the document size file from the Distributed Cache, it calculates the Jaccard Similarity.

Output: The Reducer writes the final formatted strings to an output file in the specified HDFS directory.

---

## Setup and Execution

### ` Note: The below commands are the ones used for the Hands-on. You need to edit these commands appropriately towards your Assignment to avoid errors. `

### 1. **Start the Hadoop Cluster**

Run the following command to start the Hadoop cluster:

```bash
docker compose up -d
```

### 2. **Build the Code**

Build the code using Maven:

```bash
mvn clean package
```

### 4. **Copy JAR to Docker Container**

Copy the JAR file to the Hadoop ResourceManager container:

```bash
docker cp target/DocumentSimilarity-0.0.1-SNAPSHOT.jar resourcemanager:/opt/hadoop-3.2.1/share/hadoop/mapreduce/
```

### 5. **Move Dataset to Docker Container**

Copy the dataset to the Hadoop ResourceManager container:

```bash
docker cp shared-folder/input/data/input.txt resourcemanager:/opt/hadoop-3.2.1/share/hadoop/mapreduce/
```

### 6. **Connect to Docker Container**

Access the Hadoop ResourceManager container:

```bash
docker exec -it resourcemanager /bin/bash
```

Navigate to the Hadoop directory:

```bash
cd /opt/hadoop-3.2.1/share/hadoop/mapreduce/
```

### 7. **Set Up HDFS**

Create a folder in HDFS for the input dataset:

```bash
hadoop fs -mkdir -p /input/data
```

Copy the input dataset to the HDFS folder:

```bash
hadoop fs -put ./input.txt /input/data
```

### 8. **Execute the MapReduce Job**

Run your MapReduce job using the following command: Here I got an error saying output already exists so I changed it to output1 instead as destination folder

```bash
hadoop jar /opt/hadoop-3.2.1/share/hadoop/mapreduce/WordCountUsingHadoop-0.0.1-SNAPSHOT.jar com.example.controller.Controller /input/data/input.txt /output1
```

### 9. **View the Output**

To view the output of your MapReduce job, use:

```bash
hadoop fs -cat /output1/*
```

### 10. **Copy Output from HDFS to Local OS**

To copy the output from HDFS to your local machine:

1. Use the following command to copy from HDFS:
    ```bash
    hdfs dfs -get /output1 /opt/hadoop-3.2.1/share/hadoop/mapreduce/
    ```

2. use Docker to copy from the container to your local machine:
   ```bash
   exit 
   ```
    ```bash
    docker cp resourcemanager:/opt/hadoop-3.2.1/share/hadoop/mapreduce/output1/ shared-folder/output/
    ```
3. Commit and push to your repo so that we can able to see your output


---

## Challenges and Solutions

Several challenges were encountered during this assignment, ranging from algorithmic design to implementation and environmental setup. The solutions involved a deeper understanding of the MapReduce data flow and build process.

Challenge: Calculating Jaccard Similarity in a Single Job
The most significant conceptual challenge was the realization that the Jaccard Similarity formula (|A ∩ B| / |A U B|) cannot be calculated in a single MapReduce job. While the Reducer could easily calculate the intersection (|A ∩ B|) by counting common words, it had no way of knowing the total unique word counts for each document (|A| and |B|) needed to find the union.

Solution: The problem was solved by implementing a two-job MapReduce pipeline. The first job's sole purpose was to calculate the unique word count for every document and save these sizes to a temporary file. The second job then used this pre-calculated data to solve the main similarity equation.

Challenge: Making Document Sizes Available to the Reducer
Once the two-job approach was decided, the next challenge was to make the output of Job 1 (the document sizes) available to the Reducer in Job 2.

Solution: This was overcome by using Hadoop's Distributed Cache. In the Driver, the output file from Job 1 was added to the cache before starting Job 2. Then, within the Reducer's setup() method, the code was written to open and read this cached file, loading the document sizes into a HashMap for efficient lookup during the reduce phase.

Challenge: Resolving MapReduce Type Mismatches
During initial runs, the job would fail with a Type mismatch in value from map error. This was because the Mapper was emitting <Text, Text> pairs, but the Driver had only specified the final job output, which was <Text, DoubleWritable>. Hadoop's framework was therefore expecting a DoubleWritable from the Mapper and failed when it received a Text object instead.

Solution: The fix was to be more explicit in the Driver configuration. By adding job.setMapOutputKeyClass(Text.class) and job.setMapOutputValueClass(Text.class), we clearly defined the intermediate data types being passed from the Mapper to the Reducer, which resolved the conflict with the final output types.

Challenge: Initial Compilation and Dependency Errors
The project initially failed to compile, showing errors like package org.apache.hadoop... does not exist. This indicated that the Java compiler could not find the required Hadoop libraries, even though they were listed in the pom.xml file.

Solution: The issue was resolved by understanding that the project must be built using Maven, not a direct javac command. Running mvn clean package forces Maven to read the pom.xml, download the necessary Hadoop dependencies, and correctly link them during compilation, which successfully created a runnable JAR file.

---
## Sample Input

**Input from `small_dataset.txt`**
```
Document1 This is a sample document containing words
Document2 Another document that also has words
Document3 Sample text with different words
```
## Sample Output

**Output from `small_dataset.txt`**
```
"Document1, Document2 Similarity: 0.56"
"Document1, Document3 Similarity: 0.42"
"Document2, Document3 Similarity: 0.50"
```
## Obtained Output: (Place your obtained output here.)

```
Document2, Document3 Similarity: 0.23	
Document1, Document3 Similarity: 0.13	
Document1, Document2 Similarity: 0.14	
```

Here is a visualization to show the Hadoop Job Performance using 3 datanodes and 1 datanode

<img width="984" height="1838" alt="assignment2_viz" src="https://github.com/user-attachments/assets/cd5b9646-2e17-4f53-8a14-f867d5b63095" />

