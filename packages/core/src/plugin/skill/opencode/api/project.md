# project

## GET /api/project

List known projects. Archived projects are excluded unless archived=true.

Parameters:
- `archived?: "true" | "false"` Set to true to include archived projects.

Returns: `Project[]`

## PATCH /api/project/{projectID}

Update the project canonical directory, display metadata, and workspace commands.

Body:
- `canonical?: string`
- `name?: string`
- `icon?: Project.Icon`
- `commands?: Project.Commands`

Returns: `Project`

## GET /api/project/{projectID}/directories

List known worktrees and explicit directory associations for a project.

Returns: `Project.Directories`

## POST /api/project/{projectID}/directories

Associate this exact directory with a project. VCS discovery takes precedence.

Body:
- `directory: string`
- `strategy?: string`

Returns: `Project.Directories`

## DELETE /api/project/{projectID}/directories

Remove an exact directory association from the project.

Parameters:
- `directory: string`

Returns: `Project.Directories`

## Types

- `Project`: `{ id: string; canonical: string; vcs?: string; name?: string; icon?: Project.Icon; commands?: Project.Commands; time: Project.Time; sandboxes: string[] }`
- `Project.Commands`: `{ start?: string }`
- `Project.Directories`: `Project.Directory[]`
- `Project.Directory`: `{ directory: string; strategy?: string }`
- `Project.Icon`: `{ url?: string; override?: string; color?: string }`
- `Project.Time`: `{ created: number; updated: number; active: number; archived?: number }`
