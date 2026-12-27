# DealPulse — Copilot Project Instructions

## Project objective
Build a personalized deal-scoring engine for food-delivery listings using Python and object-oriented programming.

## Architecture
- Follow the agreed modular project structure.
- Keep domain models, validation, feature calculations, scoring, ranking and explanations separate.
- Avoid putting business logic in main.py.
- Use classes for meaningful domain responsibilities and cohesive components.
- Avoid unnecessary abstractions and overengineering.

## Coding standards
- Use Python type hints.
- Prefer dataclasses for suitable domain models.
- Use descriptive names and focused methods.
- Validate input data explicitly.
- Keep functions and classes focused on a single responsibility.
- Avoid global mutable state.
- Document non-obvious business logic.
- Write unit tests using pytest.

## Engineering rules
- Do not modify unrelated files.
- Do not invent business requirements.
- Do not silently change scoring formulas or weights.
- Do not add dependencies without explaining why.
- Do not generate the entire application in one task.
- Explain architectural decisions and trade-offs before substantial changes.

## Learning constraints
The developer is learning object-oriented design and software engineering.

For each task:
1. Explain the purpose of the component.
2. State which files will be created or modified.
3. Explain class responsibilities.
4. Implement only the requested chunk.
5. Add relevant tests.
6. Explain how to run the tests.
7. Summarize important design decisions.

The developer must understand and review all generated code before proceeding.