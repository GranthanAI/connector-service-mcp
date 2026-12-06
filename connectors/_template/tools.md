# Tool text for the My App connector

Format: one `## <tool name>` section per tool in connector.yaml (the name is the remote server's tool name). Under it,
up to four labelled fields, each on one line (a line that does not start with a label continues the field above):

- description: what the tool does, as the MODEL reads it. It replaces the server's own text. Up to 300 characters.
- when_to_use: when the model should pick this tool. Up to 500 characters.
- when_not_to_use: when it should not. Up to 500 characters.
- user_description: a short plain-language text for the Settings page. Up to 200 characters.

Text before the first `## ` heading (like this) is ignored. A tool with no section here has no text.

## myapp-search
description: Search the user's own My App workspace for a text query.
when_to_use: The user asks about their own My App items.
when_not_to_use: General knowledge questions; anything that is not in the user's My App.
user_description: Search your My App

## myapp-create-item
description: Create an item in the user's My App. Only for an explicit request to create one.
when_to_use: Only when the user explicitly asks to create a new item.
when_not_to_use: The user only wants to read or search; never as a side effect of a question.
user_description: Create a My App item
