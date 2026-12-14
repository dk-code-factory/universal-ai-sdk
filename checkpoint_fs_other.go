//go:build !linux

package agents

func openCheckpointFileOperations(string) (checkpointFileOperations, error) {
	return nil, checkpointFailure(errCheckpointUnsupported, "durable_file_platform", nil)
}
