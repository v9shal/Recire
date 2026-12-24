package mvcc

type Version struct {
	VersionID   uint64
	Timestamp   int64
	Value       string
	IsTombstone bool
	ExpiresAt   int64
}

func AddVersion(versions []Version, newVer Version, maxVersions int) []Version {
	// Step 1: If the length of versions is less than maxVersions,
	//         append newVer to versions and return it.
	if maxVersions <= 0 {
		return nil
	}
	if len(versions) < maxVersions {
		return append(versions, newVer)
	}

	// Step 2: Otherwise (the slice is full), shift elements 1..end
	//         left into slots 0..end-1 using Go's built-in copy().
	if len(versions) == maxVersions {
		copy(versions, versions[1:])
		versions[len(versions)-1] = newVer
		return versions
	}
	// Step 3: Put newVer into the last slot (len(versions) - 1)
	//         and return versions.
	versions[len(versions)-1] = newVer
	return versions
}
