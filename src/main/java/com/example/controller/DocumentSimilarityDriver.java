package com.example.controller;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.DoubleWritable;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import java.io.IOException;
import java.util.HashSet;
import java.util.StringTokenizer;

import com.example.DocumentSimilarityMapper;
import com.example.DocumentSimilarityReducer;

public class DocumentSimilarityDriver {

    // --- Inner classes for Job 1: Document Size Calculation ---

    /**
     * A simple mapper for Job 1 to count unique words per document.
     * Output: (DocID, Word)
     */
    public static class DocSizeMapper extends Mapper<Object, Text, Text, Text> {
        private final Text documentId = new Text();
        private final Text word = new Text();

        @Override
        public void map(Object key, Text value, Context context) throws IOException, InterruptedException {
            String line = value.toString();
            int firstSpaceIndex = line.indexOf(' ');
            if (firstSpaceIndex == -1) return;

            documentId.set(line.substring(0, firstSpaceIndex));
            String content = line.substring(firstSpaceIndex + 1).toLowerCase().replaceAll("[^a-z\\s]", "");

            HashSet<String> uniqueWords = new HashSet<>();
            StringTokenizer tokenizer = new StringTokenizer(content);
            while (tokenizer.hasMoreTokens()) {
                uniqueWords.add(tokenizer.nextToken());
            }

            for (String uniqueWord : uniqueWords) {
                word.set(uniqueWord);
                context.write(documentId, word);
            }
        }
    }

    /**
     * A simple reducer for Job 1 to sum the unique words.
     * Output: (DocID, UniqueWordCount)
     */
    public static class DocSizeReducer extends Reducer<Text, Text, Text, IntWritable> {
        private final IntWritable result = new IntWritable();

        @Override
        public void reduce(Text key, Iterable<Text> values, Context context) throws IOException, InterruptedException {
            int count = 0;
            for (Text val : values) {
                count++;
            }
            result.set(count);
            context.write(key, result);
        }
    }

    // --- Main Method to Orchestrate Both Jobs ---
    public static void main(String[] args) throws Exception {
        if (args.length != 2) {
            System.err.println("Usage: DocumentSimilarityDriver <input_path> <output_path>");
            System.exit(-1);
        }

        Configuration conf = new Configuration();
        Path inputPath = new Path(args[0]);
        Path finalOutputPath = new Path(args[1]);
        Path intermediatePath = new Path("doc-similarity-temp"); // Temporary directory for Job 1's output
        FileSystem fs = FileSystem.get(conf);

        // Clean up previous run directories
        if (fs.exists(intermediatePath)) fs.delete(intermediatePath, true);
        if (fs.exists(finalOutputPath)) fs.delete(finalOutputPath, true);

        // --- Configure and Run Job 1 ---
        Job docSizeJob = Job.getInstance(conf, "Document Size Calculator");
        docSizeJob.setJarByClass(DocumentSimilarityDriver.class);
        docSizeJob.setMapperClass(DocSizeMapper.class); // Uses the inner class
        docSizeJob.setReducerClass(DocSizeReducer.class); // Uses the inner class
        docSizeJob.setMapOutputKeyClass(Text.class);
        docSizeJob.setMapOutputValueClass(Text.class);
        docSizeJob.setOutputKeyClass(Text.class);
        docSizeJob.setOutputValueClass(IntWritable.class);
        FileInputFormat.addInputPath(docSizeJob, inputPath);
        FileOutputFormat.setOutputPath(docSizeJob, intermediatePath);

        // Exit if Job 1 fails
        if (!docSizeJob.waitForCompletion(true)) {
            System.exit(1);
        }

        // --- Configure and Run Job 2 ---
        Job similarityJob = Job.getInstance(conf, "Jaccard Similarity");
        similarityJob.setJarByClass(DocumentSimilarityDriver.class);

        // Add the output file from Job 1 to the cache. This is the critical step.
        similarityJob.addCacheFile(new Path(intermediatePath, "part-r-00000").toUri());

        similarityJob.setMapperClass(DocumentSimilarityMapper.class); // Uses your existing Mapper file
        similarityJob.setReducerClass(DocumentSimilarityReducer.class); // Uses your existing Reducer file
        similarityJob.setMapOutputKeyClass(Text.class);
        similarityJob.setMapOutputValueClass(Text.class);
        similarityJob.setOutputKeyClass(Text.class);
        similarityJob.setOutputValueClass(DoubleWritable.class);
        FileInputFormat.addInputPath(similarityJob, inputPath);
        FileOutputFormat.setOutputPath(similarityJob, finalOutputPath);

        boolean success = similarityJob.waitForCompletion(true);
        
        // Clean up the temporary files from Job 1
        if (success) {
            fs.delete(intermediatePath, true);
        }
        
        System.exit(success ? 0 : 1);
    }
}