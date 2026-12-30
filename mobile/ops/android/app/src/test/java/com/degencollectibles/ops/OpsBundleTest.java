package com.degencollectibles.ops;

import static org.junit.Assert.*;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.Test;

public class OpsBundleTest {
    @Test public void packagedModeIsUnambiguous() throws Exception {
        String html = new String(Files.readAllBytes(Path.of("src/main/assets/public/index.html")), java.nio.charset.StandardCharsets.UTF_8);
        boolean preview = html.contains("Degen Ops · Preview");
        assertEquals(preview, html.contains("Preview role"));
        assertEquals(preview, html.contains("Jamie Park"));
        if (!preview) assertTrue(html.contains("https://ops.degencollectibles.com"));
        assertTrue(html.contains("After Hours"));
        assertTrue(html.contains("Horizon"));
    }
}
