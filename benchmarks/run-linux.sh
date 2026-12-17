#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

# Both containers use a private loopback. The benchmarks drop their own database.
image=mongo@sha256:e0ce8c35124d4a9f9785532d1f268f39e9728ffa1cb38f46fa482436424c4bd3
docker=${DOCKER_CLI:-docker}
jdk=${JAVA_HOME:-$(dirname "$(dirname "$(readlink -f "$(command -v javac)")")")}
out=${RESULTS_DIR:-"target/jmh-$(date -u +%Y%m%dT%H%M%SZ)"}
mkdir -p "$(dirname "$out")"
mkdir "$out"
out=$(realpath "$out")
echo "Saving results in $out"
mkdir "$out/lib"
test -x "$jdk/bin/javac"
"$docker" info --format '{{.OperatingSystem}} {{.KernelVersion}} {{.ServerVersion}}' > "$out/engine.txt"
git rev-parse HEAD > "$out/revision.txt"
"$jdk/bin/java" -version 2> "$out/java.txt"

sbt 'export benchmarks/Jmh/fullClasspathAsJars' > "$out/build.log" 2>&1 || { tail -20 "$out/build.log"; exit 1; }
python3 - "$out" <<'PY'
from pathlib import Path
import os, shutil, sys
out = Path(sys.argv[1])
lines = (out / "build.log").read_text().splitlines()
cp = next(s for s in reversed(lines) if s.startswith("List(") and s.endswith(")"))
roots = {"OUT": Path("target/out"), "CSR_CACHE": Path(os.getenv("COURSIER_CACHE", Path.home()/".cache/coursier/v1")),
         "SBT_BOOT": Path.home()/".sbt/boot"}
for item in cp[5:-1].split(", "):
    for key, root in roots.items():
        item = item.replace("$" + "{" + key + "}", str(root))
    jar = Path(item.split(">sha256-",1)[0])
    dest = out / "lib" / jar.name
    if dest.exists() and dest.read_bytes() != jar.read_bytes():
        raise SystemExit(f"Conflicting jars named {jar.name}")
    shutil.copyfile(jar, dest)
PY
(cd "$out/lib" && sha256sum *.jar) > "$out/jars.sha256"
if [[ ${COMPARE_700:-0} == 1 ]]; then
  curl -fsSL --retry 2 https://repo.maven.apache.org/maven2/now/sendline/mongo4s-core_3/7.0.0/mongo4s-core_3-7.0.0.jar -o "$out/release.jar"
  (cd "$out" && echo '71477bd03f497839771c318458812959226e69f75d014b8acdde42a0533ade8d  release.jar' | sha256sum -c -)
fi

db=
worker=
cleanup() {
  if [[ -n "$worker" ]]; then "$docker" stop -t 2 "$worker" >/dev/null || true; fi
  if [[ -n "$db" ]]; then "$docker" stop -t 20 "$db" >/dev/null || true; fi
}
trap cleanup EXIT
trap 'exit 130' INT TERM
db=$("$docker" run --rm -d --network none --cpuset-cpus "${DB_CPUS:-16-23}" "$image" \
  mongod --port 27018 --bind_ip 127.0.0.1 --wiredTigerCacheSizeGB 2 | tr -d '\r')
worker=$("$docker" run --rm -d --network "container:$db" --cpuset-cpus "${JVM_CPUS:-0-15}" \
  --entrypoint /bin/sleep "$image" infinity | tr -d '\r')
run() { "$docker" exec "$worker" "$@"; }
tar -C "$jdk" -cf - . | "$docker" cp - "$worker:/opt/"
tar -C "$out" -cf - lib | "$docker" cp - "$worker:/opt/"
if [[ -f "$out/release.jar" ]]; then
  tar -C "$out" -cf - release.jar | "$docker" cp - "$worker:/opt/"
fi
"$docker" exec "$db" mongosh --quiet --port 27018 --eval 'db.version()' > "$out/mongo.txt"
for id in "$db" "$worker"; do
  "$docker" exec "$id" sh -c 'readlink /proc/self/ns/net; grep Cpus_allowed_list /proc/self/status; cat /proc/net/dev'
done > "$out/network.txt"
test "$("$docker" exec "$db" readlink /proc/self/ns/net)" = "$(run readlink /proc/self/ns/net)"
test "$("$docker" inspect --format '{{.HostConfig.NetworkMode}}' "$db" | tr -d '\r')" = none
flags=(-t 1 -f 3 -wi 3 -w 1s -i 5 -r 1s -foe true -jvmArgs '-Xms1g -Xmx1g -XX:+UseG1GC -XX:ActiveProcessorCount=16')
if [[ ${SMOKE:-0} == 1 ]]; then
  flags=(-t 1 -f 1 -wi 1 -w 500ms -i 1 -r 500ms -foe true)
fi
measure() {
  local name=$1 pattern=$2 cp='/opt/lib/*'
  shift 2
  if [[ $name == release-* ]]; then cp="/opt/release.jar:$cp"; fi
  echo "$(date -u +%FT%TZ) $name"
  run /opt/bin/java -cp "$cp" org.openjdk.jmh.Main "${flags[@]}" "$@" -rf json -rff "/tmp/$name.json" "$pattern" \
    > "$out/$name.log" 2>&1 || { tail -40 "$out/$name.log"; exit 1; }
  run cat "/tmp/$name.json" > "$out/$name.json"
  python3 -c 'import json,sys; rows=json.load(open(sys.argv[1])); assert rows; print(len(rows), "results")' "$out/$name.json"
}
if [[ ${SMOKE:-0} == 1 ]]; then
  measure smoke 'RenderBenchmark.buildFilterAtOnce$|ClientBenchmark[.]|OrderCodecBenchmark[.]' -prof gc
  measure ping 'PingBenchmark.ping$'
  exit
fi
measure ping 'PingBenchmark.ping$'
for suite in ${SUITES:-OrderCodec WireFreeCodec Client Effect Aggregate WideEntity ScalarWireCodec Codec Render ErrorTranslation}; do
  pattern="^mongo4s[.]benchmarks[.]${suite}Benchmark[.]"
  if [[ -f "$out/release.jar" && ( $suite == Render || $suite == ErrorTranslation ) ]]; then
    measure "release-$suite" "$pattern" -prof gc
  fi
  measure "$suite" "$pattern" -prof gc
done
