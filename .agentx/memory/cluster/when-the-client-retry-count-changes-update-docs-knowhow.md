---
title: When the client retry count changes, update docs/knowhow/animation.html
  too, and re-film clients.gif
kind: lesson
files:
  - docs/knowhow/animation.html
  - docs/knowhow/clients.gif
agents:
  - docs-writer
  - reviewer
  - builder
date: 2027-01-01
---
The "Connecting an app" animation states the retry count in its text and picture, and the GIF is rendered from it with render-gifs.mjs, which needs ffmpeg. A review caught a stale count there that the code and the other docs did not show. ffmpeg was missing on the machine, so a temporary copy was used to film it.
