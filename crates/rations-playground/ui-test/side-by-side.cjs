// Runs the browser test files given as arguments side by side, each in a process of its own. `run.sh` starts it.
//
// Every file runs, also after one failed. The output of a file is printed in one piece when the file ends; the output
// of the failed files comes last, under their names, and the exit code is then 1.
//
// Environment: JOBS (how many files at once, default: the cores of the machine), FILE_LIMIT (seconds one file may take
// before it is stopped and counts as failed, default 600).
"use strict";

const { spawn } = require("node:child_process");
const os = require("node:os");
const path = require("node:path");

function number(name, fallback) {
  const text = process.env[name] || String(fallback);
  if (!/^[1-9]\d{0,5}$/.test(text)) {
    console.error(`${name} must be a whole number from 1, not "${text}"`);
    process.exit(2);
  }
  return Number(text);
}

const files = process.argv.slice(2);
const jobs = number("JOBS", os.availableParallelism());
const limit = number("FILE_LIMIT", 600);
const running = new Set();
const waiting = [...files];

// Stops a test with its server: they are one process group. SIGTERM lets Playwright close its browser first.
function stop(child, signal) {
  if (!child.pid) return; // never started
  try {
    process.kill(-child.pid, signal);
  } catch (error) {
    if (error.code !== "ESRCH") throw error; // ESRCH: the whole group is gone already
  }
}

function run(file) {
  return new Promise((resolve) => {
    const started = Date.now();
    const output = [];
    let hung = false;
    let child;
    let term;
    let kill;
    const finish = (ok, why) => {
      clearTimeout(term);
      clearTimeout(kill);
      running.delete(child);
      resolve({
        name: path.basename(file),
        ok,
        why,
        seconds: Math.round((Date.now() - started) / 1000),
        output: Buffer.concat(output).toString().trimEnd(),
      });
    };
    try {
      child = spawn(process.execPath, [file], { stdio: ["ignore", "pipe", "pipe"], detached: true });
    } catch (error) {
      finish(false, `not started: ${error.message}`); // spawn throws some errors and emits the others
      return;
    }
    running.add(child);
    child.on("error", (error) => finish(false, `not started: ${error.message}`));
    // Without a free file descriptor the child has no pipes.
    child.stdout?.on("data", (chunk) => output.push(chunk));
    child.stderr?.on("data", (chunk) => output.push(chunk));
    term = setTimeout(() => {
      hung = true;
      stop(child, "SIGTERM");
      kill = setTimeout(() => stop(child, "SIGKILL"), 5000);
    }, limit * 1000);
    // A server left behind by a crashed test would keep the pipes open, and so "close" away.
    child.on("exit", () => { if (!hung) stop(child, "SIGKILL"); });
    child.on("close", (code, signal) => {
      const why = hung ? `stopped after ${limit} s` : signal ? `ended by ${signal}` : `exit code ${code}`;
      finish(!hung && code === 0, why);
    });
  });
}

for (const [signal, code] of [["SIGHUP", 129], ["SIGINT", 130], ["SIGTERM", 143]]) {
  process.on(signal, () => {
    waiting.length = 0;
    for (const child of running) stop(child, "SIGTERM");
    setTimeout(() => process.exit(code), 2000);
  });
}

// However the runner ends, also by an error of its own, no test, server or browser stays behind.
process.on("exit", () => {
  for (const child of running) stop(child, "SIGKILL");
});

(async () => {
  const started = Date.now();
  const failed = [];
  const worker = async () => {
    while (waiting.length > 0) {
      const result = await run(waiting.shift());
      if (result.ok) {
        console.log(`\n== ${result.name}: ok, ${result.seconds} s\n${result.output}`);
      } else {
        failed.push(result);
        console.log(`\n== ${result.name}: FAILED, ${result.why}, ${result.seconds} s (output at the end)`);
      }
    }
  };
  await Promise.all(Array.from({ length: Math.min(jobs, files.length) }, worker));

  for (const result of failed) console.log(`\n== FAILED ${result.name}: ${result.why}\n${result.output}`);
  const seconds = Math.round((Date.now() - started) / 1000);
  console.log(`\n${files.length - failed.length} of ${files.length} files passed in ${seconds} s, ${jobs} at once`);
  if (failed.length > 0) {
    console.log(`failed: ${failed.map((result) => result.name).join(", ")}`);
    process.exitCode = 1;
  }
})();
