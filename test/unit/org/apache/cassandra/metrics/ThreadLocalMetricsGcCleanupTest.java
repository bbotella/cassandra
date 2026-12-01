/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.metrics;

import java.io.BufferedReader;
import java.io.File;
import java.io.InputStreamReader;
import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import org.junit.Test;

import static org.apache.cassandra.config.CassandraRelevantProperties.JAVA_CLASS_PATH;
import static org.apache.cassandra.config.CassandraRelevantProperties.JAVA_HOME;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * {@code cassandra.metrics.thread_local_gc_cleanup} is read once when {@link ThreadLocalMetrics} initialises, so each
 * setting is checked in its own JVM. With it off, nothing may be registered for the garbage collector to enqueue,
 * as that would make the simulator's runs depend on GC timing.
 */
public class ThreadLocalMetricsGcCleanupTest
{
    private static final String PROPERTY = "cassandra.metrics.thread_local_gc_cleanup";
    private static final String MARKER = "TRACKED_REFERENCES=";
    private static final int METRICS = 100;

    public static class Child
    {
        public static void main(String[] args) throws Exception
        {
            List<ThreadLocalCounter> counters = new ArrayList<>();
            for (int i = 0; i < METRICS; i++)
                counters.add(new ThreadLocalCounter());

            Field field = ThreadLocalMetrics.class.getDeclaredField("phantomReferences");
            field.setAccessible(true);
            System.out.println(MARKER + ((Set<?>) field.get(null)).size());
            System.out.println("KEEP_ALIVE=" + counters.size());
            System.exit(0);
        }
    }

    private static int trackedReferences(String propertyValue) throws Exception
    {
        List<String> cmd = new ArrayList<>();
        cmd.add(JAVA_HOME.getString() + File.separator + "bin" + File.separator + "java");
        if (propertyValue != null)
            cmd.add("-D" + PROPERTY + '=' + propertyValue);
        cmd.add("-Dcassandra.config=file://" + new File("test/conf/cassandra.yaml").getAbsolutePath());
        cmd.add("-cp");
        cmd.add(JAVA_CLASS_PATH.getString());
        cmd.add(Child.class.getName());

        Process process = new ProcessBuilder(cmd).redirectErrorStream(true).start();
        int result = -1;
        StringBuilder output = new StringBuilder();
        try (BufferedReader reader = new BufferedReader(new InputStreamReader(process.getInputStream())))
        {
            String line;
            while ((line = reader.readLine()) != null)
            {
                output.append(line).append('\n');
                // the test logging configuration may prefix lines printed to System.out
                int index = line.indexOf(MARKER);
                if (index >= 0)
                    result = Integer.parseInt(line.substring(index + MARKER.length()).trim());
            }
        }
        assertTrue("child JVM did not terminate", process.waitFor(2, TimeUnit.MINUTES));
        assertTrue("no result from child JVM: " + output, result >= 0);
        return result;
    }

    @Test
    public void disabledTracksNoReferences() throws Exception
    {
        assertEquals(0, trackedReferences("false"));
    }

    @Test
    public void enabledByDefaultTracksEveryMetric() throws Exception
    {
        assertTrue(trackedReferences(null) >= METRICS);
    }
}
