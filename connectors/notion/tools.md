# Tool text for the Notion connector

One section per tool in connector.yaml. Format: connectors/_template/tools.md.

## notion-search
description: Search the user's own Notion workspace (pages, databases and connected sources) for a text query.
when_to_use: The user asks about their own Notion pages, notes or databases.
when_not_to_use: General knowledge questions; anything that is not in the user's Notion.
user_description: Search your Notion

## notion-fetch
description: Open one Notion page or database by its URL or id, as found with notion-search, and return its content.
when_to_use: Read the full text of a Notion page found with notion-search.
when_not_to_use: The page has not been found yet; use notion-search first.
user_description: Read a Notion page

## notion-create-pages
description: Create new pages in the user's Notion workspace. Only for an explicit request to create a page.
when_to_use: Only when the user explicitly asks to create a new page in their Notion.
when_not_to_use: The user only wants to read, search or summarise; never as a side effect of a question.
user_description: Create a Notion page
