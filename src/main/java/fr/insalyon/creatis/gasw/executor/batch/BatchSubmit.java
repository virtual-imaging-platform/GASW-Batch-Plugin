package fr.insalyon.creatis.gasw.executor.batch;

import java.util.stream.Collectors;

import fr.insalyon.creatis.gasw.GaswException;
import fr.insalyon.creatis.gasw.GaswInput;
import fr.insalyon.creatis.gasw.execution.GaswSubmit;
import fr.insalyon.creatis.gasw.executor.batch.internals.BatchManager;

public class BatchSubmit extends GaswSubmit {

    final private BatchManager manager;
    final private BatchMonitor monitor;

    public BatchSubmit(final GaswInput gaswInput, final BatchMinorStatusGenerator minorStatusServiceGenerator, 
            final BatchManager manager, final BatchMonitor monitor) throws GaswException {
        super(gaswInput, minorStatusServiceGenerator);
        scriptName = generateScript();
        this.manager = manager;
        this.monitor = monitor;
    }

    @Override
    public String submit() throws GaswException {
        final String jobID = scriptName.substring(0, scriptName.lastIndexOf("."));
        final String params = gaswInput.getParameters().stream().collect(Collectors.joining(" "));

        monitor.add(jobID, gaswInput.getExecutableName(), jobID, params,
                gaswInput.getInvocationString(), gaswInput.getApplicationName(),
                gaswInput.getUploadURI() != null ? gaswInput.getUploadURI().toString() : null,
                gaswInput.getResource(), gaswInput.getInvocationID());
        manager.submitJob(jobID, scriptName);

        if ( ! monitor.isAlive()) {
            monitor.start();
        }
        return jobID;
    }
}
