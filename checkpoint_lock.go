package agents

// checkpointWriterLock owns its descriptors. The filesystem owner serializes
// methods, checks before each operation, and independently checks its data path.
// These advisory locks coordinate SDK writers, not arbitrary pathname mutation.
// Internal lock inodes remain after close: unlinking would split later writers
// between old and newly created inodes.
type checkpointWriterLock interface {
	check() error
	close() error
}

const checkpointLockDirectory = ".universal-checkpoint-locks"
