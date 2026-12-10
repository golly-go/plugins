package orm

import (
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

// migrationDir switches into a temp dir holding db/migrations with the given
// files and returns an isolated in-memory DB.
func migrationDir(t *testing.T, files map[string]string) *gorm.DB {
	t.Helper()

	dir := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(dir, migrationPath), 0o700))
	for name, sql := range files {
		require.NoError(t, os.WriteFile(filepath.Join(dir, migrationPath, name), []byte(sql), 0o600))
	}
	t.Chdir(dir)

	return NewInMemoryConnection(t.Name())
}

func hasTable(db *gorm.DB, name string) bool {
	return db.Migrator().HasTable(name)
}

func TestMigrationPerform_AppliesAndRecords(t *testing.T) {
	db := migrationDir(t, map[string]string{
		"1_widgets.up.sql": "CREATE TABLE widgets (id INTEGER)",
	})

	require.NoError(t, MigrationPerform(db, nil))
	assert.True(t, hasTable(db, "widgets"))

	missing, err := missingMigrations(db)
	require.NoError(t, err)
	assert.Empty(t, missing)
}

func TestMigrationPerform_FailedSQLIsAnError(t *testing.T) {
	db := migrationDir(t, map[string]string{
		"1_broken.up.sql": "CREATE TABLE (",
	})

	err := MigrationPerform(db, nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "migration 1 failed")

	missing, err := missingMigrations(db)
	require.NoError(t, err)
	assert.Len(t, missing, 1, "a failed migration is not recorded")
}

func TestMigrationPerform_UnreadableSchemaTableIsAnError(t *testing.T) {
	db := migrationDir(t, map[string]string{
		"1_widgets.up.sql": "CREATE TABLE widgets (id INTEGER)",
	})
	sqlDB, err := db.DB()
	require.NoError(t, err)
	require.NoError(t, sqlDB.Close())

	// Previously reported "Nothing to migrate" and succeeded.
	assert.Error(t, MigrationPerform(db, nil))
	assert.Error(t, MigrationVersion(db, nil))
}

func TestMigrationCommands_NilConnectionIsAnError(t *testing.T) {
	assert.ErrorIs(t, MigrationPerform(nil, nil), ErrNoConnection)
	assert.ErrorIs(t, MigrationVersion(nil, nil), ErrNoConnection)
	assert.ErrorIs(t, MigrationDown(nil, []string{"1"}), ErrNoConnection)
	assert.ErrorIs(t, MigrationInit(nil, nil), ErrNoConnection)
}

func TestMigrationDown_UnknownVersionRunsNothing(t *testing.T) {
	db := migrationDir(t, map[string]string{
		"1_widgets.up.sql":   "CREATE TABLE widgets (id INTEGER)",
		"1_widgets.down.sql": "CREATE TABLE down_ran (id INTEGER)",
	})
	require.NoError(t, db.AutoMigrate(&SchemaMigration{}))

	assert.Error(t, MigrationDown(db, []string{"1"}))
	assert.False(t, hasTable(db, "down_ran"), "the down migration must not run for an unapplied version")
}

func TestMigrationCommand_UnknownSubcommandFails(t *testing.T) {
	app := &cobra.Command{Use: "app"}
	app.AddCommand(rootCmd)
	t.Cleanup(func() { app.RemoveCommand(rootCmd) })
	app.SetOut(io.Discard)
	app.SetErr(io.Discard)

	app.SetArgs([]string{"migration", "mirgate"})
	assert.Error(t, app.Execute())
}
