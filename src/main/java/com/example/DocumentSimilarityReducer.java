package com.example;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.DoubleWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.URI;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Reducer for the Document Similarity job.
 * Receives a word and a list of document IDs containing that word.
 * It calculates the intersection size for all pairs of documents and, using
 * document sizes from the Distributed Cache, computes the Jaccard Similarity.
 */
public class DocumentSimilarityReducer extends Reducer<Text, Text, Text, Text> {

    // A map to hold the size (total unique words) of each document.
    // This will be populated from the Distributed Cache.
    private final Map<String, Integer> docSizeMap = new HashMap<>();

    // A map to store the running count of common words (intersection) for each document pair.
    private final Map<Text, Integer> intersectionMap = new HashMap<>();

    /**
     * The setup method is called once at the beginning of the task.
     * It reads the document sizes from the file in the Distributed Cache.
     * @param context The reducer's context.
     */
    @Override
    protected void setup(Context context) throws IOException, InterruptedException {
        // Get the list of cached files.
        URI[] cacheFiles = context.getCacheFiles();
        if (cacheFiles != null && cacheFiles.length > 0) {
            try {
                // Assuming the first file in the cache is our document size file.
                Path docSizePath = new Path(cacheFiles[0]);
                FileSystem fs = FileSystem.get(context.getConfiguration());
                BufferedReader reader = new BufferedReader(new InputStreamReader(fs.open(docSizePath)));
                
                String line;
                // Read the file line by line and populate the docSizeMap.
                // Expected format: DocumentID<tab>UniqueWordCount
                while ((line = reader.readLine()) != null) {
                    String[] parts = line.split("\t");
                    if (parts.length == 2) {
                        docSizeMap.put(parts[0], Integer.parseInt(parts[1]));
                    }
                }
                reader.close();
            } catch (Exception e) {
                // Handle potential errors in reading the cache file.
                throw new IOException("Error reading document size file from cache", e);
            }
        } else {
            throw new RuntimeException("Document size file not found in Distributed Cache.");
        }
    }

    /**
     * The reduce method is called for each unique word from the mapper.
     * @param key The word.
     * @param values An iterable of document IDs that contain this word.
     * @param context The context to write output to.
     */
    @Override
    public void reduce(Text key, Iterable<Text> values, Context context) throws IOException, InterruptedException {
        // Convert the iterable of document IDs to a list to allow for multiple iterations.
        List<String> docIds = new ArrayList<>();
        for (Text val : values) {
            docIds.add(val.toString());
        }

        // Generate all unique pairs of documents.
        // If a word appears in documents D1, D2, and D3, this will process pairs (D1,D2), (D1,D3), and (D2,D3).
        if (docIds.size() > 1) {
            for (int i = 0; i < docIds.size(); i++) {
                for (int j = i + 1; j < docIds.size(); j++) {
                    String doc1 = docIds.get(i);
                    String doc2 = docIds.get(j);

                    // Create a consistent, sorted key for the pair to avoid duplicates (e.g., (D1,D2) vs (D2,D1)).
                    Text pair = new Text(doc1.compareTo(doc2) < 0 ? doc1 + "," + doc2 : doc2 + "," + doc1);
                    
                    // Increment the intersection count for this pair.
                    intersectionMap.put(pair, intersectionMap.getOrDefault(pair, 0) + 1);
                }
            }
        }
    }

    /**
     * The cleanup method is called once at the end of the task.
     * It calculates the final Jaccard Similarity for each pair and writes the result.
     * @param context The reducer's context.
     */
    @Override
    protected void cleanup(Context context) throws IOException, InterruptedException {
        // Iterate over all the document pairs and their intersection counts.
        for (Map.Entry<Text, Integer> entry : intersectionMap.entrySet()) {
            Text pair = entry.getKey();
            int intersectionSize = entry.getValue();

            String[] docIds = pair.toString().split(",");
            String doc1 = docIds[0];
            String doc2 = docIds[1];

            // Retrieve the total unique word counts for each document from the map.
            Integer size1 = docSizeMap.get(doc1);
            Integer size2 = docSizeMap.get(doc2);

            // Inconsistency Check: Ensure we have the sizes for both documents before proceeding.
            if (size1 == null || size2 == null) {
                // Log an error or handle it as appropriate, but skip this calculation.
                System.err.println("Could not find document size for pair: " + pair);
                continue;
            }

            // Calculate the union size: |A U B| = |A| + |B| - |A ∩ B|
            int unionSize = size1 + size2 - intersectionSize;
            
            // Avoid division by zero if the union is empty.
            if (unionSize == 0) continue;
            
            // Calculate Jaccard Similarity.
            double similarity = (double) intersectionSize / unionSize;
            double roundedsimilarity = Math.round(similarity * 100.0) / 100.0;

            String outputKey = String.format("%s, %s Similarity: %.2f", doc1, doc2, roundedsimilarity);
        
            context.write(new Text(outputKey), new Text(""));
        }
    }
}