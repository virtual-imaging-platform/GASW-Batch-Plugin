package fr.insalyon.creatis.gasw.executor.batch.internals;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.junit.jupiter.api.Test;

import fr.insalyon.creatis.gasw.GaswException;
import fr.insalyon.creatis.gasw.executor.batch.config.json.properties.BatchConfig;
import fr.insalyon.creatis.gasw.executor.batch.config.json.properties.BatchCredentials;

public class BatchManagerTest {

    // An initialization failure propagates as a GaswException and exits Batch init and setup
    @Test
    void initPropagatesFailureAndLeavesManagerUninitialised() throws Exception {
        BatchCredentials credentials = new BatchCredentials();
        credentials.setWorkingDir("/tmp/gasw-test/");

        BatchConfig config = mock(BatchConfig.class);
        when(config.getCredentials()).thenReturn(credentials);

        BatchManager manager = new BatchManager("sim-1", config) {
            @Override
            public void checkRemoteDirs() throws GaswException {
                throw new GaswException("SSH connection refused");
            }
        };

        GaswException ex = assertThrows(GaswException.class, manager::init);

        assertTrue(ex.getMessage().contains("Failed to initialize"));
        assertFalse(manager.isInitialized());
    }
}