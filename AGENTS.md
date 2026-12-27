# Repository instructions

- Work on a feature branch and squash merge it into `main` when it is complete. Never commit to `main` directly.
- Write every commit and pull request title as a [Conventional Commit](https://www.conventionalcommits.org): `type(scope): summary`. The squashed title is what lands on `main`.
- Use Effect wherever it has a module for the job: services and layers, `Schema`, `Config`, `HttpClient`, `FileSystem`, `ChildProcess`, `Rpc`, `Schedule`, `Cron`, `DateTime`. Reach for a promise only where Pi Durable calls us or we call it. Effect 4 differs from 3, so read `node_modules/effect/AGENTS.md` rather than recalling the API.
- Use pnpm, and pin exact versions. Pi Durable is experimental and breaks between minor releases.
- Run `pnpm check` and `pnpm test` before merging. `test/bot.test.ts` runs the real bot as a child process against a fake Discord and a fake model; prove behaviour there.
