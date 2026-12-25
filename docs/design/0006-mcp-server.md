# 0006: MCP server for AI agents

Status: implemented

## Goal

An AI agent uses GoraphDB as its long-term memory, and explores a graph, without
any code written for it.

## Decisions

- **Part of the server program, written in Go, no new dependency.** With tools
  only and no sessions, the protocol is a few hundred lines.
- **Two ways to connect.** `/mcp` on every server, for shared databases and
  clusters. `-mcp-stdio` for one person: the agent's application starts the program
  and no server is needed.
- **Both protocol generations.** Version 2026-07-28 has no handshake and names its
  version in every request; 2025-11-25 and 2025-06-18 begin with `initialize`. The
  request decides. No sessions in either.
- **The rights are those of the API.** The route needs the read role, a caller only
  sees the tools of its role, and the query engine refuses writes from `query` and
  from read tokens. Requests from foreign web pages are refused as everywhere.
  Tokens are static bearer tokens; OAuth is not offered.
- **Memories are plain graph data** under their own labels, so Cypher, the console,
  backups and replication work with them.
- **Storing is repeatable.** The id of a memory is made from scope and text. A
  repeated or interrupted call can be sent again without a duplicate. Unique
  constraints on the labels of memories enforce this and make lookups fast.
- **`recall` ranks by words** (design 0005), over the text and the names it is
  about. Embeddings are optional and come from the client.
- **Through a cluster, reads are always linearizable**, whatever the server's
  default is: an agent expects to recall what it just stored.
- **Tool errors are results**, so the model reads them and can correct itself.
- **Answers are limited** to 200 rows or 64 KB, with a note that says so.

## Not included

- Access control per scope
- Resources, prompts, and progress messages of the protocol
- Memories that expire, or that replace older ones by themselves

## Tests

- Protocol: both generations, wrong headers, versions and messages, roles, standard
  input and output, cancelling
- The official TypeScript clients (`@modelcontextprotocol/sdk` 1.32.3 and
  `@modelcontextprotocol/client` 2.6.0) over both connections and versions
- Storing the same facts from 32 callers at once creates each of them once
- Cluster: stored through any node, recalled through every node
