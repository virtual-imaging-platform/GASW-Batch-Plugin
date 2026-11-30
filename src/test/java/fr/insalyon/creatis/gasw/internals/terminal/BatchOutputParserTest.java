package fr.insalyon.creatis.gasw.internals.terminal;


import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.*;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Answers;
import org.mockito.MockedStatic;

import fr.insalyon.creatis.gasw.GaswExitCode;
import fr.insalyon.creatis.gasw.GaswOutput;
import fr.insalyon.creatis.gasw.bean.Job;
import fr.insalyon.creatis.gasw.dao.DAOFactory;
import fr.insalyon.creatis.gasw.dao.JobDAO;
import fr.insalyon.creatis.gasw.execution.GaswStatus;
import fr.insalyon.creatis.gasw.executor.batch.BatchOutputParser;
import fr.insalyon.creatis.gasw.executor.batch.internals.BatchJob;

class BatchOutputParserTest {

    private MockedStatic<DAOFactory> daoFactoryStatic;
    private BatchJob batchJob;

    @BeforeEach
    void setUp() throws Exception {
        
        Job job = mock(Job.class);
        when(job.getId()).thenReturn("test");
        when(job.getFileName()).thenReturn("test");
        when(job.getStatus()).thenReturn(GaswStatus.COMPLETED);

        JobDAO jobDAO = mock(JobDAO.class);
        when(jobDAO.getJobByID(anyString())).thenReturn(job);

        DAOFactory factory = mock(DAOFactory.class, Answers.RETURNS_DEEP_STUBS);
        when(factory.getJobDAO()).thenReturn(jobDAO);

        daoFactoryStatic = mockStatic(DAOFactory.class);
        daoFactoryStatic.when(DAOFactory::getDAOFactory).thenReturn(factory);

        batchJob = mock(BatchJob.class, Answers.RETURNS_DEEP_STUBS);
        when(batchJob.getData().getJobID()).thenReturn("test");
    }

    @AfterEach
    void tearDown() {
        daoFactoryStatic.close();
    }

    private BatchOutputParser newParser() {
        BatchOutputParser parser = new BatchOutputParser(batchJob);
        parser.setDownloadRetryWaitMs(0); 
        return parser;
    }

    @Test
    void downloadSucceedsFirstTime() throws Exception {
        GaswOutput output = newParser().getGaswOutput();

        verify(batchJob, times(1)).download();
        assertNotNull(output);
    }

    @Test
    void downloadSucceedsAfterTwoFailures() throws Exception {
        doThrow(new RuntimeException("SSH cut"))
            .doThrow(new RuntimeException("SSH cut"))
            .doNothing()
            .when(batchJob).download();

        GaswOutput output = newParser().getGaswOutput();

        verify(batchJob, times(3)).download();
        assertNotNull(output);
    }

    @Test
    void downloadAlwaysFailsReturnsUndefinedWithoutException() throws Exception {
        doThrow(new RuntimeException("SSH cut")).when(batchJob).download();

        GaswOutput output = assertDoesNotThrow(() -> newParser().getGaswOutput());

        verify(batchJob, times(5)).download();
        assertEquals(GaswExitCode.UNDEFINED, output.getExitCode());
    }
}