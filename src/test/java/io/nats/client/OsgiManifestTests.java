// Copyright 2026 The NATS Authors
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at:
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package io.nats.client;

import org.junit.jupiter.api.Test;

import java.io.File;
import java.util.LinkedHashSet;
import java.util.Set;
import java.util.jar.Attributes;
import java.util.jar.JarFile;
import java.util.jar.Manifest;

import static org.junit.jupiter.api.Assertions.*;

public class OsgiManifestTests {

    @Test
    public void publicApiPackagesAreExported() throws Exception {
        String jarPath = System.getProperty("jnats.jar");
        assertNotNull(jarPath, "jnats.jar system property is not set");
        File jar = new File(jarPath);
        assertTrue(jar.isFile(), "jnats jar not found: " + jar.getAbsolutePath());

        try (JarFile jarFile = new JarFile(jar)) {
            Manifest manifest = jarFile.getManifest();
            assertNotNull(manifest, "jar has no manifest");
            Attributes attrs = manifest.getMainAttributes();

            String exportPackage = attrs.getValue("Export-Package");
            assertNotNull(exportPackage, "Export-Package header is missing");

            Set<String> exported = packageNames(exportPackage);
            assertTrue(exported.contains("io.nats.client"), "missing io.nats.client in " + exportPackage);
            assertTrue(exported.contains("io.nats.client.api"), "missing io.nats.client.api in " + exportPackage);
            assertTrue(exported.contains("io.nats.client.impl"), "missing io.nats.client.impl in " + exportPackage);
            assertTrue(exported.contains("io.nats.client.support"), "missing io.nats.client.support in " + exportPackage);
            assertTrue(exported.contains("io.nats.service"), "missing io.nats.service in " + exportPackage);
            assertFalse(exported.contains("io.nats.jnats"), "io.nats.jnats must stay private: " + exportPackage);

            String privatePackage = attrs.getValue("Private-Package");
            assertNotNull(privatePackage, "Private-Package header is missing");
            Set<String> priv = packageNames(privatePackage);
            assertTrue(priv.contains("io.nats.jnats"), "io.nats.jnats should remain Private-Package: " + privatePackage);
            assertFalse(priv.contains("io.nats.client.impl"), "impl should be exported, not private: " + privatePackage);
            assertFalse(priv.contains("io.nats.client.support"), "support should be exported, not private: " + privatePackage);
        }
    }

    private static Set<String> packageNames(String header) {
        Set<String> names = new LinkedHashSet<>();
        StringBuilder current = new StringBuilder();
        boolean inQuotes = false;
        for (int i = 0; i < header.length(); i++) {
            char c = header.charAt(i);
            if (c == '"') {
                inQuotes = !inQuotes;
                current.append(c);
            } else if (c == ',' && !inQuotes) {
                addPackageName(names, current.toString());
                current.setLength(0);
            } else {
                current.append(c);
            }
        }
        addPackageName(names, current.toString());
        return names;
    }

    private static void addPackageName(Set<String> names, String clause) {
        String trimmed = clause.trim();
        if (trimmed.isEmpty()) {
            return;
        }
        int semi = trimmed.indexOf(';');
        names.add(semi < 0 ? trimmed : trimmed.substring(0, semi).trim());
    }
}
