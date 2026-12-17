package com.qlangtech.plugins.incr.flink.launch.clustertype.deploy;

import org.junit.Before;
import org.junit.Test;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.time.Duration;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * 本机执行通道单测（纯本地临时目录，无外部依赖）
 *
 * @author 百岁 (baisui@qlangtech.com)
 * @date 2026/12/17
 */
public class LocalExecChannelTest {

    private LocalExecChannel channel;
    private File tempDir;

    @Before
    public void setUp() throws Exception {
        this.channel = new LocalExecChannel();
        this.tempDir = Files.createTempDirectory("local-exec-channel-test").toFile();
        tempDir.deleteOnExit();
    }

    @Test
    public void testExecEcho() {
        ExecResult result = channel.exec("echo hello");
        assertTrue(result.success());
        assertTrue(result.stdout().contains("hello"));
        assertTrue(result.stderr().isEmpty());
    }

    @Test
    public void testExecExitCode() {
        ExecResult result = channel.exec("exit 3");
        assertEquals(3, result.exitCode());
        assertFalse(result.success());
    }

    @Test
    public void testExecTimeout() {
        try {
            channel.exec("sleep 10", Duration.ofMillis(300));
            throw new AssertionError("expect exec timeout exception");
        } catch (IllegalStateException e) {
            assertTrue(e.getMessage().contains("timeout"));
        }
    }

    @Test
    public void testPathExistsAndWritableDir() throws IOException {
        assertFalse(channel.pathExists(tempDir.getAbsolutePath() + "/not-exist.txt"));
        assertTrue(channel.pathExists(tempDir.getAbsolutePath()));

        File readonlyDir = new File(tempDir, "readonly");
        assertTrue(readonlyDir.mkdir() || readonlyDir.isDirectory());
        assertTrue(readonlyDir.setWritable(false, false));
        try {
            assertFalse(channel.isWritableDir(readonlyDir.getAbsolutePath()));
        } finally {
            readonlyDir.setWritable(true, false);
        }
        assertTrue(channel.isWritableDir(tempDir.getAbsolutePath()));
    }

    @Test
    public void testReadAndWriteFileRoundtrip() throws IOException {
        // 父目录需已存在（与SFTP put语义对称）
        File parent = new File(tempDir, "sub");
        assertTrue(parent.mkdir() || parent.isDirectory());
        String path = new File(parent, "config.yaml").getAbsolutePath();
        byte[] content = "taskmanager.numberOfTaskSlots: 1".getBytes(StandardCharsets.UTF_8);
        channel.writeFile(path, content);
        assertTrue(channel.pathExists(path));
        assertEquals(new String(content, StandardCharsets.UTF_8)
                , new String(channel.readFile(path), StandardCharsets.UTF_8));
    }

    @Test
    public void testTotalPhysicalMemoryMB() {
        long memoryMB = channel.totalPhysicalMemoryMB();
        assertTrue("expect physical memory detected, actual:" + memoryMB, memoryMB > 0);
    }

    @Test
    public void testExecResultCombinedOutput() {
        ExecResult r1 = new ExecResult(0, "out", "err");
        assertEquals("out\nerr", r1.combinedOutput());
        ExecResult r2 = new ExecResult(1, "", "err-only");
        assertEquals("err-only", r2.combinedOutput());
        ExecResult r3 = new ExecResult(1, "out-only", null);
        assertEquals("out-only", r3.combinedOutput());
    }
}
