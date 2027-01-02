---
title: The playground dataset preview must send every setting that Create uses,
  or the preview and the written rows differ
kind: lesson
files:
  - crates/rations-playground/ui/datasets.js
  - crates/rations-playground/src/dataset/generate.rs
agents:
  - builder
  - reviewer
date: 2027-01-02
---
The preview in the New dataset form sends only its fields, so a setting chosen in the form, such as an index language, is missing from the preview, and the written rows then differ from the ones shown. Any new form setting that changes generated values must also be sent by the preview and must redraw it when it changes.
