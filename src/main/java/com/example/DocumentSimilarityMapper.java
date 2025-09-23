package com.example;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;
import java.io.IOException;
import java.util.HashSet;
import java.util.StringTokenizer;

/**
 * Mapper for the Document Similarity job.
 * Reads each document line, processes the text, and emits a key-value pair 
 * for each unique word: (word, documentID).
 * This output is essential for the reducer to find documents with common words.
 */
public class DocumentSimilarityMapper extends Mapper<Object, Text, Text, Text> {
    
    // Reusable Hadoop Text objects for efficiency
    private Text word = new Text();
    private Text documentId = new Text();

    /**
     * The map function is called for each line in the input file.
     * @param key The byte offset of the line in the file (ignored).
     * @param value A Text object containing one line from the input file (e.g., "Document1 text...").
     * @param context The context to write the output key-value pairs to.
     */
    @Override
    public void map(Object key, Text value, Context context) throws IOException, InterruptedException {
        String line = value.toString();
        
        // Split the line into document ID and its content.
        // Assumes the first token is the ID.
        int firstSpaceIndex = line.indexOf(' ');
        if (firstSpaceIndex == -1) {
            return; // Skip malformed lines that have no content.
        }
        
        String docIdString = line.substring(0, firstSpaceIndex);
        String content = line.substring(firstSpaceIndex + 1);
        
        // Per the assignment, convert text to a consistent case and remove punctuation[cite: 26].
        // This regex removes anything that is not a letter or whitespace.
        content = content.toLowerCase().replaceAll("[^a-z\\s]", "");
        
        // Use a HashSet to automatically handle unique words for this document.
        HashSet<String> uniqueWords = new HashSet<>();
        StringTokenizer tokenizer = new StringTokenizer(content);
        while (tokenizer.hasMoreTokens()) {
            uniqueWords.add(tokenizer.nextToken());
        }
        
        // Set the document ID that will be used for all words in this line.
        documentId.set(docIdString);
        
        // For each unique word in the document, emit a (word, documentID) pair.
        for (String uniqueWord : uniqueWords) {
            word.set(uniqueWord);
            context.write(word, documentId);
        }
    }
}
