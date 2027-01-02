package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func helperScript(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	script, err := os.ReadFile("create-cluster")
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "create-cluster"), script, 0600)) //nolint:gosec // Fixed filename in the private test directory.
	return dir
}

func runHelper(dir, command string) error {
	cmd := exec.Command("bash", "create-cluster", command)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "PATH="+dir+":"+os.Getenv("PATH"))
	return cmd.Run()
}

func TestHelperOwnership(t *testing.T) {
	dir := helperScript(t)
	root := filepath.Join(dir, ".ccheck")
	node := filepath.Join(root, "30001")
	require.NoError(t, os.MkdirAll(node, 0700))
	require.NoError(t, os.WriteFile(filepath.Join(node, "server.pid"), []byte("1234"), 0600))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "redis-cli"), []byte("#!/bin/sh\ncase \"$*\" in\n *shutdown*) touch stopped;;\n *) echo process_id:5678;;\nesac\n"), 0700)) //nolint:gosec // Executable test double in t.TempDir.
	require.Error(t, runHelper(dir, "stop"))
	require.NoFileExists(t, filepath.Join(dir, "stopped"))
	require.Error(t, runHelper(dir, "clean"))
	require.NoError(t, os.Remove(filepath.Join(node, "server.pid")))
	require.NoError(t, os.WriteFile(filepath.Join(root, ".managed"), nil, 0600))
	other := filepath.Join(dir, "unrelated.log")
	require.NoError(t, os.WriteFile(other, nil, 0600))
	require.NoError(t, runHelper(dir, "clean"))
	require.FileExists(t, other)
	require.NoDirExists(t, root)
}

func TestHelperCreateUsesClusterCLI(t *testing.T) {
	dir := helperScript(t)
	node := filepath.Join(dir, ".ccheck", "30001")
	require.NoError(t, os.MkdirAll(node, 0700))
	require.NoError(t, os.WriteFile(filepath.Join(node, "server.pid"), []byte("1234"), 0600))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "config.sh"), []byte("NODES=1\nREPLICAS=0\n"), 0600))
	stub := `#!/bin/sh
case "$*" in
 *INFO*) echo process_id:1234;;
 *CONFIG*) echo "$PWD/.ccheck/30001";;
 *) echo "$*" > command; exit 3;;
esac
`
	require.NoError(t, os.WriteFile(filepath.Join(dir, "redis-cli"), []byte(stub), 0700)) //nolint:gosec // Executable test double in t.TempDir.
	require.Error(t, runHelper(dir, "create"))
	cmd, err := os.ReadFile(filepath.Join(dir, "command"))
	require.NoError(t, err)
	require.Equal(t, "--cluster create 127.0.0.1:30001 --cluster-replicas 0\n", string(cmd))
}
