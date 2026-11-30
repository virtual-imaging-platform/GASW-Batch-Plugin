package fr.insalyon.creatis.gasw.executor.batch;

import java.io.File;

import fr.insalyon.creatis.gasw.GaswConstants;
import fr.insalyon.creatis.gasw.GaswException;
import fr.insalyon.creatis.gasw.GaswExitCode;
import fr.insalyon.creatis.gasw.GaswOutput;
import fr.insalyon.creatis.gasw.execution.GaswOutputParser;
import fr.insalyon.creatis.gasw.execution.GaswStatus;
import fr.insalyon.creatis.gasw.executor.batch.internals.BatchJob;
import lombok.extern.slf4j.Slf4j;

@Slf4j
public class BatchOutputParser extends GaswOutputParser {

    final private BatchJob batchJob;
    private static final int DOWNLOAD_MAX_RETRY = 5;
    private static final long DOWNLOAD_RETRY_WAIT_MS = 30_000; // 30 seconds
    private long downloadRetryWaitMs = DOWNLOAD_RETRY_WAIT_MS;


    public BatchOutputParser(final BatchJob batchJob) {
        super(batchJob.getData().getJobID());
        this.batchJob = batchJob;
    }

    @Override
    public GaswOutput getGaswOutput() throws GaswException {
        final File stdOut = getAppStdFile(GaswConstants.OUT_EXT, GaswConstants.OUT_ROOT);
        final File stdErr = getAppStdFile(GaswConstants.ERR_EXT, GaswConstants.ERR_ROOT);
        GaswExitCode gaswExitCode = GaswExitCode.UNDEFINED;
        int exitCode;

        if ( ! downloadWithRetry()) {
            log.error("Could not download outputs for job {} after {} attempts, job will be reported as failed",
                    job.getId(), DOWNLOAD_MAX_RETRY);
            return new GaswOutput(job.getId(), GaswExitCode.UNDEFINED, "", uploadedResults,
                    appStdOut, appStdErr, stdOut, stdErr);
        }

        moveProvenanceFile(".");

        if (job.getStatus() != GaswStatus.DELETED) {
            exitCode = parseStdOut(stdOut);
            exitCode = parseStdErr(stdErr, exitCode);
            gaswExitCode = GaswExitCode.fromExitCode(exitCode);
        } else {
            gaswExitCode = GaswExitCode.EXECUTION_CANCELED;
            parseNonStdOut(GaswExitCode.EXECUTION_CANCELED.getExitCode());
        }

        return new GaswOutput(job.getId(), gaswExitCode, "", uploadedResults,
                appStdOut, appStdErr, stdOut, stdErr);
    }

    private boolean downloadWithRetry() {
        for (int attempt = 1; attempt <= DOWNLOAD_MAX_RETRY; attempt++) {
            try {
                batchJob.download();
                return true;
            } catch (Exception e) {
                log.warn("Download of outputs failed for job {} (attempt {}/{}): {}",
                        job.getId(), attempt, DOWNLOAD_MAX_RETRY, e.getMessage());
                if (attempt < DOWNLOAD_MAX_RETRY) {
                    try {
                        Thread.sleep(downloadRetryWaitMs);
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        return false;
                    }
                }
            }
        }
        return false;
    }
    @Override
    protected void resubmit() throws GaswException {
        throw new GaswException("Resubmit not implemented in gasw-batch!");
    }
    public void setDownloadRetryWaitMs(long waitMs) {
        this.downloadRetryWaitMs = waitMs;
    }
}
