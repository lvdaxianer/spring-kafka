package com.ecommerce.kafka.dlq;

import com.ecommerce.kafka.util.JsonUtils;
import com.fasterxml.jackson.core.type.TypeReference;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * 死信队列进度文件管理器
 * <p>
 * 负责管理死信队列的处理进度，包括：
 * 1. 进度文件的读写
 * 2. 进度状态的持久化
 * 3. 已耗尽记录的转移
 * </p>
 * <p>
 * 文件结构：
 * - 进度目录：{dlqDirectory}/progress/
 * - 进度文件：{dlqFileName}.progress.json
 * - 终极失败目录：{dlqDirectory}/exhausted/
 * - 终极失败文件：exhausted-{date}.log
 * </p>
 *
 * @author lvdaxianer
 * @date 2024-01-01
 */
@Component
public class DlqProgressManager {

    private static final Logger log = LoggerFactory.getLogger(DlqProgressManager.class);

    /**
     * 日期格式化器，用于文件名中的日期
     */
    private static final DateTimeFormatter DATE_FORMATTER = DateTimeFormatter.ofPattern("yyyy-MM-dd");

    /**
     * 进度文件后缀
     */
    private static final String PROGRESS_SUFFIX = ".progress.json";

    /**
     * 终极失败文件前缀
     */
    private static final String EXHAUSTED_PREFIX = "exhausted-";

    /**
     * 终极失败文件后缀
     */
    private static final String EXHAUSTED_SUFFIX = ".log";

    /**
     * 死信队列文件存储目录
     */
    @Value("${app.kafka.dlq.directory:./logs/dlq}")
    private String dlqDirectory;

    /**
     * 进度文件存储目录，为空则使用默认目录{dlqDirectory}/progress
     */
    @Value("${app.kafka.dlq.progress-directory:}")
    private String progressDirectory;

    /**
     * 终极失败文件存储目录，为空则使用默认目录{dlqDirectory}/exhausted
     */
    @Value("${app.kafka.dlq.exhausted-directory:}")
    private String exhaustedDirectory;

    /**
     * 获取进度文件路径
     *
     * @param dlqFileName 死信队列文件名
     * @return 进度文件路径
     */
    public Path getProgressFilePath(String dlqFileName) {
        String progressDir = getProgressDirectory();
        String progressFileName = dlqFileName + PROGRESS_SUFFIX;
        return Paths.get(progressDir, progressFileName);
    }

    /**
     * 获取终极失败文件路径
     *
     * @return 终极失败文件路径
     */
    public Path getExhaustedFilePath() {
        String exhaustedDir = getExhaustedDirectory();
        String date = LocalDate.now().format(DATE_FORMATTER);
        String fileName = EXHAUSTED_PREFIX + date + EXHAUSTED_SUFFIX;
        return Paths.get(exhaustedDir, fileName);
    }

    /**
     * 加载进度记录
     * <p>
     * 如果进度文件不存在，创建新的进度记录
     * </p>
     *
     * @param dlqFileName 死信队列文件名
     * @return 进度记录
     */
    public DlqProgressRecord loadProgress(String dlqFileName) {
        Path progressFile = getProgressFilePath(dlqFileName);
        
        if (Files.exists(progressFile)) {
            try {
                String json = Files.readString(progressFile);
                if (StringUtils.isNotBlank(json)) {
                    DlqProgressRecord record = JsonUtils.fromJson(json, DlqProgressRecord.class);
                    if (record != null) {
                        log.debug("加载进度记录: fileName={}, {}", dlqFileName, record.getStatistics());
                        return record;
                    }
                }
            } catch (Exception e) {
                log.error("加载进度记录失败: fileName={}, error={}", dlqFileName, e.getMessage());
            }
        }
        
        // 创建新的进度记录
        DlqProgressRecord record = new DlqProgressRecord(dlqFileName);
        log.debug("创建新的进度记录: fileName={}", dlqFileName);
        return record;
    }

    /**
     * 保存进度记录
     *
     * @param progress 进度记录，不能为null
     */
    public void saveProgress(DlqProgressRecord progress) {
        if (progress == null || StringUtils.isBlank(progress.getFileName())) {
            return;
        }
        
        Path progressFile = getProgressFilePath(progress.getFileName());
        
        try {
            // 确保目录存在
            Files.createDirectories(progressFile.getParent());
            
            // 写入进度文件（带文件锁）
            String json = JsonUtils.toPrettyJson(progress);
            writeWithLock(progressFile, json);
            
            log.debug("保存进度记录: fileName={}, {}", 
                    progress.getFileName(), progress.getStatistics());
        } catch (Exception e) {
            log.error("保存进度记录失败: fileName={}, error={}", 
                    progress.getFileName(), e.getMessage(), e);
        }
    }

    /**
     * 将已耗尽的记录转移到终极失败文件
     *
     * @param dlqFile        死信队列文件路径
     * @param exhaustedLines 已耗尽的行号列表
     * @param progress       进度记录
     */
    public void transferExhaustedRecords(Path dlqFile, int[] exhaustedLines, 
            DlqProgressRecord progress) {
        if (exhaustedLines == null || exhaustedLines.length == 0) {
            return;
        }
        
        try {
            // 读取死信队列文件
            List<String> allLines = Files.readAllLines(dlqFile);
            
            // 获取已耗尽的记录内容
            StringBuilder exhaustedContent = new StringBuilder();
            for (int lineNumber : exhaustedLines) {
                if (lineNumber >= 0 && lineNumber < allLines.size()) {
                    String line = allLines.get(lineNumber);
                    if (StringUtils.isNotBlank(line)) {
                        exhaustedContent.append(line).append("\n");
                    }
                    // 标记为已转移
                    DlqProgressRecord.RecordProgress recordProgress = 
                            progress.getRecordProgress(lineNumber);
                    if (recordProgress != null) {
                        recordProgress.markExhausted();
                    }
                }
            }
            
            if (exhaustedContent.length() > 0) {
                // 写入终极失败文件
                Path exhaustedFile = getExhaustedFilePath();
                Files.createDirectories(exhaustedFile.getParent());
                appendWithLock(exhaustedFile, exhaustedContent.toString());
                
                log.info("转移已耗尽记录: from={}, to={}, count={}", 
                        dlqFile.getFileName(), exhaustedFile.getFileName(), exhaustedLines.length);
            }
        } catch (Exception e) {
            log.error("转移已耗尽记录失败: dlqFile={}, error={}", 
                    dlqFile, e.getMessage(), e);
        }
    }

    /**
     * 获取所有待处理的死信队列文件
     *
     * @return 死信队列文件路径列表
     */
    public List<Path> getPendingDlqFiles() {
        Path dlqDir = Paths.get(dlqDirectory);
        
        if (!Files.exists(dlqDir)) {
            return List.of();
        }
        
        try (Stream<Path> stream = Files.list(dlqDir)) {
            return stream
                    .filter(Files::isRegularFile)
                    .filter(p -> p.getFileName().toString().startsWith("dlq-"))
                    .filter(p -> p.getFileName().toString().endsWith(".log"))
                    .sorted(Comparator.comparing(Path::getFileName))
                    .collect(Collectors.toList());
        } catch (IOException e) {
            log.error("获取死信队列文件列表失败: error={}", e.getMessage());
            return List.of();
        }
    }

    /**
     * 初始化进度记录的总行数
     *
     * @param progress   进度记录
     * @param dlqFile    死信队列文件路径
     */
    public void initTotalLines(DlqProgressRecord progress, Path dlqFile) {
        try {
            long lineCount = Files.lines(dlqFile).count();
            progress.setTotalLines((int) lineCount);
            log.debug("初始化进度记录总行数: fileName={}, totalLines={}", 
                    progress.getFileName(), lineCount);
        } catch (IOException e) {
            log.error("初始化进度记录总行数失败: fileName={}, error={}", 
                    progress.getFileName(), e.getMessage());
        }
    }

    /**
     * 使用文件锁写入文件
     * <p>
     * 使用FileLock保证多线程/多进程写入安全，会先清空文件再写入
     * </p>
     *
     * @param filePath 文件路径，不能为null
     * @param content  写入内容，不能为空
     * @throws IOException 写入失败时抛出
     */
    private void writeWithLock(Path filePath, String content) throws IOException {
        try (java.io.RandomAccessFile raf = new java.io.RandomAccessFile(filePath.toFile(), "rw");
             FileChannel channel = raf.getChannel()) {
            
            FileLock lock = channel.lock();
            try {
                // 清空文件后写入新内容
                raf.setLength(0);
                raf.write(content.getBytes(java.nio.charset.StandardCharsets.UTF_8));
            } finally {
                lock.release();
            }
        }
    }

    /**
     * 使用文件锁追加写入文件
     * <p>
     * 使用FileLock保证多线程/多进程写入安全，内容追加到文件末尾
     * </p>
     *
     * @param filePath 文件路径，不能为null
     * @param content  追加内容，不能为空
     * @throws IOException 写入失败时抛出
     */
    private void appendWithLock(Path filePath, String content) throws IOException {
        try (java.io.RandomAccessFile raf = new java.io.RandomAccessFile(filePath.toFile(), "rw");
             FileChannel channel = raf.getChannel()) {
            
            FileLock lock = channel.lock();
            try {
                // 移动到文件末尾追加内容
                raf.seek(raf.length());
                raf.write(content.getBytes(java.nio.charset.StandardCharsets.UTF_8));
            } finally {
                lock.release();
            }
        }
    }

    /**
     * 获取进度目录
     * <p>
     * 如果未配置进度目录，则使用默认目录{dlqDirectory}/progress
     * </p>
     *
     * @return 进度目录路径
     */
    private String getProgressDirectory() {
        return StringUtils.isNotBlank(progressDirectory) ? progressDirectory : dlqDirectory + "/progress";
    }

    /**
     * 获取终极失败目录
     * <p>
     * 如果未配置终极失败目录，则使用默认目录{dlqDirectory}/exhausted
     * </p>
     *
     * @return 终极失败目录路径
     */
    private String getExhaustedDirectory() {
        return StringUtils.isNotBlank(exhaustedDirectory) ? exhaustedDirectory : dlqDirectory + "/exhausted";
    }
}
