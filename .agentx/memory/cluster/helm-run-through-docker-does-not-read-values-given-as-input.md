---
title: helm run through docker does not read values given as input unless the -i
  option is passed
kind: lesson
files:
  - deploy/helm/test.sh
agents:
  - tester
  - builder
date: 2027-01-01
---
When helm runs through docker, values piped in as input are silently missing, so the render uses defaults. deploy/helm/test.sh now passes -i for this reason. Keep -i when changing how helm is called.
