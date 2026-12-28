package mysql

import "slices"

// Every tp-archiver setup below runs with the old and the new version.
func init() {
	compareStrategies["archive"] = append(compareStrategies["archive"],
		compareStrategy{Name: "tp-archiver, Parquet, date index, 4 workers, 4 readers", Format: "parquet", ByDate: true, Workers: 4, Readers: 4})
	keep := map[string][]string{
		"purge": {
			"pt-archiver, bulk delete, date index, 4 processes",
			"tp-archiver, default options",
			"tp-archiver, 4 workers, 4 readers",
			"tp-archiver, date index",
			"tp-archiver, date index, 4 workers",
			"tp-archiver, date index, 4 workers, 4 readers",
		},
		"archive": {
			"pt-archiver, bulk delete, date index, 4 processes",
			"tp-archiver, default options (Parquet)",
			"tp-archiver, Parquet, date index, 4 workers, 4 readers",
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

// explain logs how MySQL reads one window of the key walk, with all columns
// and with the key only.
func (c *comparison) explain(where string) {
	c.Helper()
	for _, from := range []int{0, c.rows / 2} {
		for _, cols := range []string{"*", "id"} {
			for _, analyze := range []string{"", "ANALYZE "} {
				q := "SELECT " + cols + " FROM " + benchTable + " WHERE (" + where + ") AND id > ? AND id <= ? ORDER BY id LIMIT 1000"
				var plan string
				if err := c.db.QueryRow("EXPLAIN "+analyze+"FORMAT=TREE "+q, from, from+50000).Scan(&plan); err != nil {
					c.Logf("explain: %v", err)
				}
				c.Logf("PLAN %s%s\n%s", analyze, q, plan)
			}
		}
	}
}
