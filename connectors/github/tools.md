# Tool text for the GitHub connector

One section per tool in connector.yaml. Format: connectors/_template/tools.md.

## search_repositories
description: Search GitHub repositories. Always scope the query: org:NAME or user:LOGIN, plus optional short keywords (an unscoped search scans all of GitHub and times out). An organisation login is usually its name without spaces (Granthan AI = org:GranthanAI). Never a whole sentence.
when_to_use: The user asks to find, list or open one of their (or their organisation's) GitHub repositories, or a repository must be found before reading it. If a search finds nothing or times out, retry with a narrower scope (org: or user:) and fewer words.
when_not_to_use: Questions that are not about GitHub repositories.
user_description: Search GitHub repositories

## get_file_contents
description: Read a file, or list a directory, in a GitHub repository. Give owner and repo as in a search result (full_name is owner/repo); an empty path lists the repository root.
when_to_use: Read a file or directory from a GitHub repository the user named, or that a search found, to answer questions about its contents.
when_not_to_use: The repository or path is not known yet.
user_description: Read a file on GitHub

## search_code
description: Search code across GitHub repositories the user can access.
when_to_use: The user asks where something is defined or used in their GitHub code.
when_not_to_use: The question is not about code on GitHub.
user_description: Search code on GitHub

## list_issues
description: List the issues of a GitHub repository, newest first, optionally filtered by state or label.
when_to_use: The user asks what issues are open or recent in a repository.
when_not_to_use: The user asks about one specific issue; use issue_read.
user_description: List GitHub issues

## issue_read
description: Read one GitHub issue by repository and number (owner, repo, issue_number); with its comments if asked.
when_to_use: Read one GitHub issue, with its comments, by number.
when_not_to_use: The issue number is not known; use list_issues first.
user_description: Read a GitHub issue

## issue_write
description: Open a new issue in a GitHub repository. Only for an explicit request to create an issue.
when_to_use: Only when the user explicitly asks to open a new issue in a repository.
when_not_to_use: The user only wants to read or search issues; never as a side effect of a question.
user_description: Create a GitHub issue
