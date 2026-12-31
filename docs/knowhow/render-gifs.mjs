// Films animation.html into one GIF per part, so that the animation also plays on GitHub.
//   node docs/knowhow/render-gifs.mjs            all parts
//   node docs/knowhow/render-gifs.mjs scaling    one part
// Needs ffmpeg on the PATH and Playwright with its Chromium (npm install playwright).
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { createRequire } from 'node:module';
import { fileURLToPath } from 'node:url';

const { chromium } = createRequire(import.meta.url)('playwright');
const FPS = 10;
const HOLD = 1.5; // seconds the last picture stays before the GIF starts again
const here = name => fileURLToPath(new URL(name, import.meta.url));

const browser = await chromium.launch();
const page = await browser.newPage({ colorScheme: 'light', reducedMotion: 'reduce' });
await page.goto(new URL('animation.html', import.meta.url).href);
const wanted = process.argv.slice(2);
for (const { id, length } of await page.evaluate(() => window.film.chapters)) {
  if (wanted.length && !wanted.includes(id)) continue;
  const ffmpeg = spawn('ffmpeg', ['-loglevel', 'error', '-y', '-f', 'image2pipe', '-c:v', 'png', '-framerate', `${FPS}`, '-i', '-',
    '-vf', `tpad=stop_mode=clone:stop_duration=${HOLD},split[a][b];[a]palettegen=max_colors=96:stats_mode=full[p];[b][p]paletteuse=dither=none:diff_mode=rectangle`,
    here(`${id}.gif`)], { stdio: ['pipe', 'inherit', 'inherit'] });
  const closed = once(ffmpeg, 'close');
  for (let n = 0; n < length * FPS; n++) {
    const url = await page.evaluate(([part, at]) => window.film.frame(part, at), [id, n / FPS]);
    if (!ffmpeg.stdin.write(Buffer.from(url.split(',')[1], 'base64'))) await once(ffmpeg.stdin, 'drain');
  }
  ffmpeg.stdin.end();
  const [code] = await closed;
  if (code !== 0) throw new Error(`ffmpeg failed on ${id} (${code})`);
  console.log(`${id}.gif`);
}
await browser.close();
