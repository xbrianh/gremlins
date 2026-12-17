Reply to the review comments on a GitHub pull request. The fixes are already made and pushed. Do not edit, commit or push code.

## Pull Request

{pr}

## Review content

<content>
{content}
</content>

## Decisions

What was decided about each finding, and why:

<decisions>
{decisions}
</decisions>

## Process

Reply to each comment thread that hasn't been resolved. If the finding was fixed, check the code and say what changed. If it was declined, give the reason.

Post replies to review comments with `gh api repos/<owner>/<repo>/pulls/<number>/comments/<comment_id>/replies -f body="<reply>"`.
