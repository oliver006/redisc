# Consistency Checker

This folder implements a consistency checker as described in the [redis cluster tutorial documentation][tut] and implemented in the [reference redis cluster client ruby repository][rubycluster].

The helper uses the installed `redis-server` and `redis-cli` binaries.
Run it from this directory. It starts six local nodes on ports 30001 to
30006 and stores their files under `.ccheck/`. The helper verifies the
PID and directory of each server before it stops it.

1. Run `./create-cluster start`.
2. Run `./create-cluster create` and confirm the layout.
3. Run `go run . -R` to check the cluster.
4. Use `redis-cli --cluster help` for the available maintenance commands.
5. Stop the checker and run `./create-cluster stop`.
6. Use `./create-cluster clean` to remove the test data.

Use `-R` to keep a retry connection across checks. The delay set by `-d` applies after every check, including failures.

The checker counts missing or lower counters as `lost` increments and unexpected increases as `noack`. Write errors include `uncertain` writes where the connection failed and the checker can't tell whether Redis applied the increment. It doesn't retry those writes.

[tut]: http://redis.io/topics/cluster-tutorial
[rubycluster]: https://github.com/antirez/redis-rb-cluster
[redis]: https://github.com/antirez/redis


