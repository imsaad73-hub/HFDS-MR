"""Execution back-ends. Both expose the same interface, so every pipeline stage is written once.
   LocalBackend  : faithful single-machine emulation of Hadoop Streaming semantics (map per input file ->
                   optional combiner -> hash partitioner -> sort by key spec -> reducer per partition).
                   Used for the smoke test and for development; it is NOT a performance measurement.
   HadoopBackend : submits real `hadoop jar hadoop-streaming-*.jar` jobs and uses `hdfs dfs` for storage."""
import concurrent.futures as cf
import glob
import os
import shlex
import shutil
import subprocess
import sys
import tempfile

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "mapreduce"))
import common  # noqa: E402  (jpartition emulates the Java hash partitioner)

TAB = "\t"


class Backend:
    counters = None

    def say(self, *a):
        print("[hfds]", *a, file=sys.stderr, flush=True)


# =============================================================================== local emulation
class LocalBackend(Backend):
    def __init__(self, root, workers=None):
        self.root = os.path.abspath(root)
        self.workers = workers or min(8, os.cpu_count() or 1)
        os.makedirs(self.root, exist_ok=True)

    def p(self, path):
        return os.path.join(self.root, path.lstrip("/"))

    # ---- storage -----------------------------------------------------------------------------
    def mkdir(self, path): os.makedirs(self.p(path), exist_ok=True)
    def exists(self, path): return os.path.exists(self.p(path))

    def rm(self, path):
        q = self.p(path)
        shutil.rmtree(q) if os.path.isdir(q) else (os.remove(q) if os.path.exists(q) else None)

    def put(self, local, remote):
        self.mkdir(os.path.dirname(remote)); shutil.copy(local, self.p(remote))

    def get(self, remote, local):
        os.makedirs(os.path.dirname(os.path.abspath(local)), exist_ok=True)
        with open(local, "w") as out:
            for l in self.cat(remote):
                out.write(l if l.endswith("\n") else l + "\n")

    def ls(self, path):
        q = self.p(path)
        if os.path.isfile(q):
            return [path]
        return [os.path.join(path, f) for f in sorted(os.listdir(q)) if not f.startswith(("_", "."))]

    def cat(self, path):
        for f in self.ls(path):
            with open(self.p(f)) as fh:
                for l in fh:
                    yield l

    def count_lines(self, path):
        return sum(1 for _ in self.cat(path))

    # ---- one streaming job ---------------------------------------------------------------------
    def run_job(self, name, inputs, output, mapper, reducer=None, combiner=None, files=(), reduces=1,
                key_fields=1, sort_spec=None, part_fields=1, whole_files=False, extra_conf=None):
        self.say("job", name, "->", output)
        self.rm(output); os.makedirs(self.p(output))
        wd = tempfile.mkdtemp(prefix="hfds_job_")
        try:
            for f in files:
                shutil.copy(f, os.path.join(wd, os.path.basename(f)))
            ins = [f for i in inputs for f in self.ls(i)]
            env = dict(os.environ, OMP_NUM_THREADS="1", PYTHONHASHSEED="0")
            outs = [os.path.join(wd, "_map%05d.out" % i) for i in range(len(ins))]

            def run_map(i):
                e = dict(env, mapreduce_map_input_file="hdfs://local" + ins[i], mapreduce_task_partition=str(i))
                with open(self.p(ins[i])) as src, open(outs[i], "w") as dst:
                    r = subprocess.run(mapper, stdin=src, stdout=dst, stderr=subprocess.PIPE, cwd=wd, env=e, text=True)
                self._check(name, "map %d (%s)" % (i, ins[i]), r)
                if combiner:
                    srt = outs[i] + ".sorted"
                    self._sort(outs[i], srt, key_fields, sort_spec)
                    with open(srt) as s2, open(outs[i], "w") as d2:
                        r = subprocess.run(combiner, stdin=s2, stdout=d2, stderr=subprocess.PIPE, cwd=wd, env=e, text=True)
                    self._check(name, "combine %d" % i, r)
            with cf.ThreadPoolExecutor(self.workers) as ex:
                list(ex.map(run_map, range(len(ins))))

            if reducer is None:                                           # map-only job
                for i, o in enumerate(outs):
                    shutil.move(o, self.p(output) + "/part-m-%05d" % i)
                return
            buckets = [open(os.path.join(wd, "_red%05d.in" % r), "w") for r in range(reduces)]
            for o in outs:
                with open(o) as fh:
                    for l in fh:
                        key = TAB.join(l.rstrip("\n").split(TAB)[:part_fields])
                        buckets[common.jpartition(key, reduces)].write(l if l.endswith("\n") else l + "\n")
            for b in buckets:
                b.close()

            def run_red(r):
                src, srt = os.path.join(wd, "_red%05d.in" % r), os.path.join(wd, "_red%05d.sorted" % r)
                self._sort(src, srt, key_fields, sort_spec)
                with open(srt) as s2, open(self.p(output) + "/part-%05d" % r, "w") as d2:
                    res = subprocess.run(reducer, stdin=s2, stdout=d2, stderr=subprocess.PIPE, cwd=wd, env=env, text=True)
                self._check(name, "reduce %d" % r, res)
            with cf.ThreadPoolExecutor(self.workers) as ex:
                list(ex.map(run_red, range(reduces)))
        finally:
            shutil.rmtree(wd, ignore_errors=True)

    @staticmethod
    def _sort(src, dst, key_fields, sort_spec):
        spec = shlex.split(sort_spec) if sort_spec else ["-k1,%d" % key_fields]
        subprocess.run(["sort", "-t", TAB, "-s"] + spec + ["-o", dst, src], check=True, env=dict(os.environ, LC_ALL="C"))

    def _check(self, name, what, r):
        for l in r.stderr.splitlines():
            if l.startswith("reporter:counter:"):
                g, c, v = l[len("reporter:counter:"):].split(",")
                self.counters = self.counters or {}
                self.counters[(g, c)] = self.counters.get((g, c), 0) + int(v)
        if r.returncode != 0:
            raise RuntimeError("job %s: %s failed (exit %d)\n%s" % (name, what, r.returncode, r.stderr[-2000:]))


# =============================================================================== Hadoop cluster
class HadoopBackend(Backend):
    def __init__(self, streaming_jar=None, reduces_default=32, split_whole=10 * 2 ** 30, queue="fraud"):
        self.jar = streaming_jar or os.environ.get("HADOOP_STREAMING_JAR") or self._find_jar()
        self.queue, self.split_whole = queue, split_whole

    @staticmethod
    def _find_jar():
        home = os.environ.get("HADOOP_HOME", "/opt/hadoop")
        c = glob.glob(os.path.join(home, "share/hadoop/tools/lib/hadoop-streaming-*.jar"))
        if not c:
            raise SystemExit("hadoop-streaming jar not found: set HADOOP_STREAMING_JAR")
        return c[0]

    def _dfs(self, *args, **kw):
        return subprocess.run(["hdfs", "dfs"] + list(args), check=kw.get("check", True), text=True,
                              capture_output=kw.get("capture", False))

    def mkdir(self, path): self._dfs("-mkdir", "-p", path)
    def rm(self, path): self._dfs("-rm", "-r", "-f", "-skipTrash", path, check=False)
    def exists(self, path): return self._dfs("-test", "-e", path, check=False).returncode == 0
    def put(self, local, remote): self.mkdir(os.path.dirname(remote)); self._dfs("-put", "-f", local, remote)

    def get(self, remote, local):
        os.makedirs(os.path.dirname(os.path.abspath(local)), exist_ok=True)
        with open(local, "w") as out:
            for l in self.cat(remote):
                out.write(l)

    def ls(self, path):
        r = self._dfs("-ls", "-C", path, capture=True)
        return [l for l in r.stdout.split("\n") if l and not os.path.basename(l).startswith(("_", "."))]

    def cat(self, path):
        isdir = self._dfs("-test", "-d", path, check=False).returncode == 0
        p = subprocess.Popen(["hdfs", "dfs", "-cat", path.rstrip("/") + ("/part-*" if isdir else "")],
                             stdout=subprocess.PIPE, text=True)
        for l in p.stdout:
            yield l
        p.wait()

    def count_lines(self, path): return sum(1 for _ in self.cat(path))

    def run_job(self, name, inputs, output, mapper, reducer=None, combiner=None, files=(), reduces=32,
                key_fields=1, sort_spec=None, part_fields=1, whole_files=False, extra_conf=None):
        self.say("submit", name)
        self.rm(output)
        conf = {"mapreduce.job.name": "hfds-" + name, "mapreduce.job.queuename": self.queue,
                "mapreduce.map.memory.mb": 4096, "mapreduce.reduce.memory.mb": 8192,
                "stream.num.map.output.key.fields": key_fields}
        if whole_files:                                   # one map task per file => one task per partition
            conf["mapreduce.input.fileinputformat.split.minsize"] = self.split_whole
        if key_fields > 1 or sort_spec:
            conf["mapreduce.job.output.key.comparator.class"] = "org.apache.hadoop.mapreduce.lib.partition.KeyFieldBasedComparator"
            conf["mapreduce.partition.keycomparator.options"] = sort_spec or ("-k1,%d" % key_fields)
        if part_fields != key_fields:
            conf["mapreduce.partition.keypartitioner.options"] = "-k1,%d" % part_fields
        conf.update(extra_conf or {})
        cmd = ["hadoop", "jar", self.jar]
        for k, v in conf.items():
            cmd += ["-D", "%s=%s" % (k, v)]
        if files:
            cmd += ["-files", ",".join(files)]
        for i in inputs:
            cmd += ["-input", i]
        cmd += ["-output", output, "-mapper", " ".join(map(shlex.quote, mapper))]
        if reducer is None:
            cmd += ["-numReduceTasks", "0"]
        else:
            cmd += ["-numReduceTasks", str(reduces), "-reducer", " ".join(map(shlex.quote, reducer))]
        if combiner:
            cmd += ["-combiner", " ".join(map(shlex.quote, combiner))]
        if part_fields != key_fields or key_fields > 1 or sort_spec:
            cmd += ["-partitioner", "org.apache.hadoop.mapred.lib.KeyFieldBasedPartitioner"]
        subprocess.run(cmd, check=True)
