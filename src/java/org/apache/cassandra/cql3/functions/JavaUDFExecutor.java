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

import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.apache.cassandra.concurrent.NamedThreadFactory;
import org.apache.cassandra.security.SecurityThreadGroup;
import org.apache.cassandra.utils.ExecutorUtils;

/**
 * Lazily created executor for {@link JavaBasedUDFunction}, kept outside that class so that shutting it down does not
 * initialise {@link JavaBasedUDFunction}, which loads the ECJ compiler classes and is pointless if no Java UDF ran.
 * The executor, and its JMX registration, now appear on first use of a Java UDF rather than at class load.
 */
public final class JavaUDFExecutor
{
    private static volatile UDFExecutorService executor;

    private JavaUDFExecutor() {}

    static UDFExecutorService get()
    {
        UDFExecutorService result = executor;
        if (result == null)
        {
            synchronized (JavaUDFExecutor.class)
            {
                result = executor;
                if (result == null)
                {
                    // use a JVM standard ExecutorService as ExecutorPlus references internal
                    // classes, which triggers AccessControlException from the UDF sandbox
                    executor = result = new UDFExecutorService(new NamedThreadFactory("UserDefinedFunctions",
                                                                                      Thread.MIN_PRIORITY,
                                                                                      UDFunction.udfClassLoader,
                                                                                      new SecurityThreadGroup("UserDefinedFunctions", null, UDFunction::initializeThread)),
                                                               "userfunction");
                }
            }
        }
        return result;
    }

    public static void shutdownAndWait(long timeout, TimeUnit unit) throws InterruptedException, TimeoutException
    {
        UDFExecutorService current = executor;
        if (current != null)
            ExecutorUtils.shutdownAndWait(timeout, unit, current);
    }
}
