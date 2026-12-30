// Copyright (c) 2017-2023 VMware, Inc. or its affiliates
// SPDX-License-Identifier: Apache-2.0

package commanders

import (
	"bytes"
	"fmt"
	"log"
	"os/exec"
	"path/filepath"
	"strconv"

	"github.com/greenplum-db/gpupgrade/idl"
	"github.com/greenplum-db/gpupgrade/testutils/exectest"
)

var MigrationScriptPhases = []idl.Step{idl.Step_initialize, idl.Step_finalize, idl.Step_revert, idl.Step_stats}

var psqlCommand = exec.Command

func SetPsqlCommand(command exectest.Command) {
	psqlCommand = command
}

func ResetPsqlCommand() {
	psqlCommand = exec.Command
}

func executeSQLCommand(gphome string, port int, database string, sql string) ([]byte, error) {
	cmd := psqlCommand(filepath.Join(gphome, "bin", "psql"), "--no-psqlrc", "--quiet",
		"-d", database,
		"-h", "localhost",
		"-p", strconv.Itoa(port),
		"-c", sql)
	return runGeneratorCommand(cmd)
}

var psqlFileCommand = exec.Command

func SetPsqlFileCommand(command exectest.Command) {
	psqlFileCommand = command
}

func ResetPsqlFileCommand() {
	psqlFileCommand = exec.Command
}

func newSQLFileCommand(gphome string, port int, database string, path string, args ...string) *exec.Cmd {
	args = append(args,
		"--no-psqlrc", "--quiet",
		"-d", database,
		"-h", "localhost",
		"-p", strconv.Itoa(port),
		"-f", path)

	return psqlFileCommand(filepath.Join(gphome, "bin", "psql"), args...)
}

func ApplySQLFile(gphome string, port int, database string, path string, args ...string) ([]byte, error) {
	cmd := newSQLFileCommand(gphome, port, database, path, args...)
	cmd.Env = []string{}

	// The phase log includes both the executed SQL and client diagnostics.
	log.Printf("Executing: %q", cmd.String())
	output, err := cmd.CombinedOutput()
	if err != nil {
		return nil, fmt.Errorf("%s failed with %s: %w", cmd.String(), output, err)
	}
	return output, nil
}

var bashCommand = exec.Command

func SetBashCommand(command exectest.Command) {
	bashCommand = command
}

func ResetBashCommand() {
	bashCommand = exec.Command
}

func executeBashFile(gphome string, port int, path string, database string) ([]byte, error) {
	cmd := bashCommand(path, gphome, strconv.Itoa(port), database)
	return runGeneratorCommand(cmd)
}

// Only stdout can become migration SQL. Keep client diagnostics in the log
// even when the command succeeds.
func runGeneratorCommand(cmd *exec.Cmd) ([]byte, error) {
	cmd.Env = []string{}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr

	log.Printf("Executing: %q", cmd.String())
	output, err := cmd.Output()
	if err != nil {
		diagnostic := stderr.Bytes()
		if len(diagnostic) == 0 {
			diagnostic = output
		}
		return nil, fmt.Errorf("%q failed: %w\n%s", cmd.String(), err, diagnostic)
	}
	if stderr.Len() > 0 {
		log.Printf("%s: %s", cmd.Path, stderr.String())
	}

	return output, nil
}
