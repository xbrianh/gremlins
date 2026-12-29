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

Only inline review comment threads are reply targets; top-level issue comments are not. Once you establish there are no unresolved review threads to answer, post nothing and call `Done` as your next and final action. A successful empty review-comment listing (`[]`) establishes this even if the PR has top-level issue comments. Do not check again or send a text-only summary first. A failed lookup does not establish that there are no comments.

Otherwise, reply to each comment thread that hasn't been resolved. If the finding was fixed, check the code and say what changed. If it was declined, give the reason.

Post replies to review comments with `gh api repos/<owner>/<repo>/pulls/<number>/comments/<comment_id>/replies -f body="<reply>"`.

Once the last required reply has posted successfully, call `Done`. Do not finish before all required replies have posted successfully.
