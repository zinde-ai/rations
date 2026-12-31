---
tools: [commands]
---
One run builds one task: what the user asks for.

- Read the sections of `docs/SPEC.md` and the entries of `docs/DECISIONS.md` about its subject first (search, do not read these two whole).
- Plan a change that a reviewer reads in 15 minutes, and list the rest as out of scope.
- Name the test that proves each acceptance criterion.
- Leave `tasks` empty. A Rations change goes through all the layers it needs in one piece, and two builds at the same time are too much for one machine.
- For an open question, choose the best answer yourself, and write it down as an assumption that starts with "Decision:" and gives the reason. The builder records it in `docs/DECISIONS.md`. Ask the user only about what the owner decided before, and about steps that cannot be undone.
