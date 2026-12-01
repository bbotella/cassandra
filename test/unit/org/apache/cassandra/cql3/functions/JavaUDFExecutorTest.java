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
package org.apache.cassandra.cql3.functions;

import java.io.InputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import org.junit.Test;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class JavaUDFExecutorTest
{
    private static final String EXECUTOR = JavaUDFExecutor.class.getName();

    /** Defines JavaUDFExecutor itself and records every class it causes to be loaded. */
    private static final class RecordingLoader extends ClassLoader
    {
        final List<String> requested = new ArrayList<>();

        RecordingLoader()
        {
            super(JavaUDFExecutorTest.class.getClassLoader());
        }

        @Override
        protected synchronized Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException
        {
            if (!name.equals(EXECUTOR))
            {
                requested.add(name);
                return super.loadClass(name, resolve);
            }
            try (InputStream in = getParent().getResourceAsStream(name.replace('.', '/') + ".class"))
            {
                byte[] bytes = in.readAllBytes();
                return defineClass(name, bytes, 0, bytes.length);
            }
            catch (Exception e)
            {
                throw new ClassNotFoundException(name, e);
            }
        }
    }

    /**
     * Shutting down in-JVM dtest instances must not initialise JavaBasedUDFunction, which loads the signed ECJ classes
     * (a source of NoClassDefFoundError in the simulator, see CASSANDRA-21801) even when no Java UDF ever ran.
     */
    @Test
    public void shutdownWithoutUseDoesNotLoadJavaBasedUDFunctionOrEcj() throws Exception
    {
        RecordingLoader loader = new RecordingLoader();
        Class<?> executor = loader.loadClass(EXECUTOR);
        executor.getMethod("shutdownAndWait", long.class, TimeUnit.class).invoke(null, 1L, TimeUnit.SECONDS);

        assertFalse(loader.requested.toString(), loader.requested.contains(JavaBasedUDFunction.class.getName()));
        assertTrue(loader.requested.toString(), loader.requested.stream().noneMatch(n -> n.startsWith("org.eclipse.jdt")));
    }
}
