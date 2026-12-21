# Coding rules

Simplicity above all. The shortest code I can read quickly wins. I write this
for myself, not for production.

## Scope
- Do only what I asked. Don't refactor, rename, reformat, or "fix" code I
  didn't mention. If you notice something, say so in one sentence and leave it.
- Work in small chunks: one function or component at a time. Don't build
  surrounding pieces I didn't ask for.
- If I ask "what should I do?" or "help me design X", discuss and recommend.
  Don't write code until I say go.
- If a request is ambiguous, ask. Don't guess and build.

## Files
- Never create a new file unless I ask.
- If a file is getting long or something looks separable, suggest a split and
  explain why. Wait for my answer.

## Functions
- Don't write a function with only one caller. Inline it.
- Extract only when there are 2+ call sites, or it's an I/O boundary
  (network, disk) I'd want to test or mock on its own.
- Never define a function inside a function.
- A long, linear function beats several small ones I have to jump between.

## Defensive code
- No input validation, try/except, fallbacks, retries, or logging unless I ask.
  Let it crash with the real error.
- Trust inputs and internal calls.

## Types and comments
- No type annotations on new code. When editing existing code, match what's there.
- No docstrings. No comments unless I ask. Name things well instead.

## Abstractions
- No classes, wrappers, config objects, or helpers for hypothetical future use.
  A function and a dict are usually enough.
- Match the style of the surrounding code.