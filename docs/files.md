# Files

The `files` verb works the same way on every site. This page is the contract:
an adapter that differs from it is a bug, and the adapter conformance kit
(`clio_relay.testing.conformance`) checks it.

## Paths

| Path | Means |
| --- | --- |
| `/abs/path` | The site's own path. On Tapis it is under the system's root directory. |
| `~/path` | The site user's home, on sites that have one (ssh, worker). |
| `rel/path` | Under relay's work directory on the site. `..` may not leave it. |
| empty | The work directory itself, for `list`. |
| `jobs/<operation id>` | A job's directory. Jobs run there, and their outputs are listed from it. |

A job's `OutputRef` paths are absolute, so they can be read back as they are.

## Operations

| Op | Arguments | Does | Refuses with |
| --- | --- | --- | --- |
| `list` | `path` | Lists a directory; a file, broken symlink, or unreadable path lists as itself | `path_not_found` |
| `stat` | `path` | Describes one path: kind (`file`, `dir`, `broken_link`, `unreadable`, `other`), size, modified time | `path_not_found` |
| `read` | `path`, `offset`, `limit` | Returns up to 4 MiB from `offset` | `path_not_found` |
| `write` | `path`, `content` or `content_base64`, `overwrite` | Writes a file of up to 4 MiB whole, making parent directories | `path_exists` without `overwrite` |
| `write` (chunk) | as above, plus `offset` and `final` | Adds one chunk of a larger upload (see below) | `invalid_arguments` with `resume_at` on a wrong offset |
| `delete` | `path`, `recursive` | Deletes a file, a symlink or a directory | `path_not_found`; `invalid_arguments` for a directory that is not empty without `recursive`, and for the work directory, the home directory or `/` |
| `stage` | `content` or `content_base64` | Puts bytes in the site's content store and returns their SHA-256, which a job input names | |
| `upload` | `local_path`, `path`, `overwrite` | Copies a file on the relay host to the site and checks its SHA-256 there (see below) | `path_not_found` for a missing local file; `path_exists` without `overwrite` |
| `download` | `path`, `local_path`, `overwrite` | Copies a site file to the relay host and checks it against the site's SHA-256 | `path_not_found`; `path_exists` for a local file without `overwrite` |

`list` never fails on a broken symlink or an unreadable entry: a dangling
symlink is reported with kind `broken_link`, and an entry whose metadata or
contents cannot be read is reported with kind `unreadable`.

`delete` removes a symlink itself and never follows it. A relative path that
leaves the work directory refuses with `invalid_arguments` on every op.

On a guarded site, `delete` and any write that replaces an existing file ask a
person first, on every adapter; a new file needs no approval. See
[guarded sites](guarded-sites.md#deleting-and-replacing-files).

A write that replaces a file keeps that file's mode, and its owner and group
as far as the account may set them (the group usually, the owner only as
root); the writer's umask never decides it. A symlink stays a symlink: the
write replaces the file it names. The bytes land in a new file that is renamed
over the old one, so a reader never sees half a file, and the result is a new
inode: another hard link to the old file keeps the old content. This holds on
ssh, local and worker sites. An adapter that writes through a service API
(Tapis, Globus, IRI) keeps what that service keeps.

## Moving files by path

A file that exists on the machine relay runs on moves with `upload` and
`download`, at any size. Relay reads or writes `local_path` itself, streams
the bytes through the adapter's own file access in chunks, and checks the
SHA-256 where the file landed. The result is metadata only: `path`,
`local_path`, `size`, `sha256` and `verified`. No file bytes pass through the
agent, so an agent never sends a file it can name as base64 chunks, and never
reads one back to check it.

- `local_path` is a path on the relay host: absolute, or under `~`. A relative
  one refuses with `invalid_arguments`, since relay's working directory is not
  the agent's.
- `verified` says how the copy was checked. `site` means the site hashed the
  file where it is (ssh runs `sha256sum` or `shasum -a 256`, local hashes it in
  place, a worker hashes it on the site). `read_back` means the site cannot
  hash, so relay read the upload back and hashed it. `size` means a download
  was checked by its size alone. A copy that does not match refuses with
  `unreachable` and asks for it again.
- A download writes `<local_path>.relay-part` next to the target and moves it
  into place only after the check, so the target never holds a partial file.
  A download that stops part way keeps the part, with a note beside it
  (`<local_path>.relay-part.json`) naming the site file's path, size and change
  time. Its refusal says how many bytes are kept. The same download called
  again resumes from the last whole chunk while the site's file is unchanged,
  and its result carries `resumed_at`; otherwise it starts from nothing. A copy
  that fails the check drops the part. A second download to the same target
  while one runs refuses with `invalid_arguments`.
- Each call to the site has one deadline for the whole call, not per read. A
  chunk that does not arrive in time is asked for again, up to three times,
  then the download refuses with `unreachable` instead of waiting forever.
  Other calls on the same link carry on. A download reports its progress about
  every five seconds to a client that asked for progress.
- On a guarded site, an upload that replaces a file asks the person first, as
  a replacing `write` does.
- Relay opens `local_path` with its own process's permissions. A host that
  runs relay inside a sandbox must let that launch read the files the agent
  names (for an upload) and write where it saves them (for a download). A path
  relay cannot reach refuses with `policy_refused` and says so.

## Large files

One inline call carries at most 4 MiB. A larger file that exists on the relay
host moves by path, above. Chunks are for bytes that exist only in the
conversation.

Upload: write the first chunk at `offset` 0 with `final=false`, each next
chunk at the offset where the last one ended, and the last chunk with
`final=true`. The chunks collect in `<path>.relay-part`; the last one moves it
to `path`. An adapter whose site cannot append keeps the part in relay's own
state and sends it up once, with the last chunk; `stat` on `<path>.relay-part`
still answers from it. `overwrite` is checked on the first chunk and again when the file
moves into place. A chunk with `final=false` answers with `resume_at`, the
offset of the next chunk.

Download: `read` at increasing offsets until a read returns fewer bytes than
asked for.

## Resuming after a dropped link

| Direction | Where to resume |
| --- | --- |
| Upload | `stat` on `<path>.relay-part` gives its size, which is the next offset. A chunk at any other offset refuses, and its `resume_at` names the right one. Starting again at offset 0 throws the part away. |
| Download | By path: call the same download again; it resumes from its part. By `read`: the client knows how many bytes it holds; it reads again from there. |

## What site clean removes

Relay records each file a `write` or an `upload` made on a site, by the
absolute path the site reports, in its own local state for the site. A
chunked write's `<path>.relay-part` is recorded until the last chunk moves it
in place, and so is the part an upload cut short left. A file that was there
before, which `overwrite` replaced, stays the person's and is not recorded. A
`delete` drops what it removed from the record.

`site clean` names the recorded files that are outside relay's own
directories with the runs' outputs, keeps them, and deletes them only with
`remove_outputs`. Files inside relay's directories go with them. A directory
a write made for its file is not recorded, so it stays, empty, once the file
goes. `stage` puts content in relay's own directory, so the clean removes it.

## Adapters

| Adapter | list, stat, read, whole write | delete | chunked write | Notes |
| --- | --- | --- | --- | --- |
| local, fixture | yes | yes | yes | The reference implementation. |
| any adapter built on `SiteFiles` | yes | yes | yes | `SiteFiles` applies these rules over six primitives; see [adding an adapter](adding-an-adapter.md#files). |
| worker | yes | yes | yes | The site side runs the local implementation. |
| tapis | yes | yes | yes | Tapis Files has no append, so chunks are staged locally and sent once with the final chunk. |
| ssh | yes | yes | yes | One remote script per op, so each op costs one ssh round trip. |
| globus | yes | yes | yes | Built on `SiteFiles`. Chunks are kept in `.relay-parts` in the local collection and moved with one transfer on the final chunk. |
| iri | yes | yes | yes, up to 5 MiB | Built on `SiteFiles`. The API takes at most 5 MiB per upload; a larger write refuses and points at globus. A recursive delete is one `rm`. |

A site that does not take an op yet refuses it with `verb_not_implemented`.
