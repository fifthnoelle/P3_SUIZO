package com.suizo.video;

import java.io.File;
import java.security.NoSuchAlgorithmException;
import java.util.Arrays;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;



public class ProducerMain {


    public static void main(String[] args) throws InterruptedException {


        // 1. Read Config

        ConfigReader config = new ConfigReader();



        if (config.directories.isEmpty()) {
            System.err.println("Error: No video directory specified in config.");
            return;
        }


        String dirPath = config.directories.get(0);
        File folder = new File(dirPath);
        File[] videoFiles = folder.listFiles((dir, name) -> name.toLowerCase().endsWith(".mp4"));

        if (videoFiles == null || videoFiles.length == 0) {
            System.err.println("No .mp4 files found in: " + folder.getAbsolutePath());
            return;
        }

        Arrays.sort(videoFiles, (a, b) -> a.getName().compareTo(b.getName()));

        System.out.println("Starting Producers: " + config.producerThreads + " threads for " + videoFiles.length + " videos.");



        // 2. Start Client Connections

        ProducerClient client = new ProducerClient("localhost", 50051);
        ExecutorService producerPool = Executors.newFixedThreadPool(config.producerThreads);



        // 3. Assign Folders to Threads

        for (File video : videoFiles) {


            producerPool.submit(() -> {

                try {
                    client.uploadVideo(video.getAbsolutePath());


                } catch (InterruptedException e) {
                    throw new RuntimeException(e);

                } catch (NoSuchAlgorithmException e) {
                    throw new RuntimeException(e);

                }

            });


        }

        producerPool.shutdown();


        if (producerPool.awaitTermination(1, TimeUnit.HOURS)) {
            System.out.println("All uploads finished.");

        } else {
            System.err.println("Uploads timed out.");
        }

        client.shutdown();


    }


}