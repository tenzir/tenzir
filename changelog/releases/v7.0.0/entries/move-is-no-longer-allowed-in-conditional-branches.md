---
title: '`move` is no longer allowed in conditional branches'
type: change
authors:
  - IyeOnline
created: 2026-12-03T14:24:13.16905Z
---

Starting with Tenzir v7, assignments reject `move` in a branch that a conditional expression may skip, such as `a = move x if condition` or `a = y else move x`. Previously, such an assignment removed `x` from every event, even where the branch was not taken.
