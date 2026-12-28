package mysql

import "slices"

// Every tp-archiver setup below runs with the old and the new version.
func init() {
	keep := map[string][]string{
		"purge": {
			"pt-archiver, bulk delete, date index",
			"pt-archiver, bulk delete, date index, 4 processes",
			"tp-archiver, default options",
			"tp-archiver, 4 workers",
			"tp-archiver, 4 workers, 4 readers",
			"tp-archiver, date index",
			"tp-archiver, date index, 4 workers",
			"tp-archiver, date index, 4 workers, 4 readers",
		},
		"archive": {
			"pt-archiver, bulk delete, date index, 4 processes",
			"tp-archiver, default options (Parquet)",
			"tp-archiver, JSON lines, 4 workers",
			"tp-archiver, JSON lines, date index, 4 workers, 4 readers",
		},
	}
	for kind, names := range keep {
		var all []compareStrategy
		for _, st := range compareStrategies[kind] {
			if !slices.Contains(names, st.Name) {
				continue
			}
			all = append(all, st)
			if st.PT == nil {
				st.Name, st.Old = "old "+st.Name, true
				all = append(all, st)
			}
		}
		compareStrategies[kind] = all
	}
}
