# Runbook: AWS account set-up

Why this exists: Terraform needs credentials to run, so the first few steps can't be Terraform
(ADR 0009, design doc D8). Part 1 is done once by the owner, before slice 1b. Part 2 is done once,
after slice 1b has been applied. Everything else is code.

Checked against the AWS documentation on 2026-11-12. AWS changes its sign-up and console flows
often; if a screen doesn't match, trust the screen, note the difference here, and carry on with
the same intent.

Rules while following this:

- Region is **us-west-2 (Oregon)** for everything (region selector, top right of the
  console). Identity Center lives in the region you enable it in; moving it later means deleting
  it and starting over.
- Root is used in Part 1, steps 1 to 6 only. Once step 7 works you never sign in as root again,
  except in the emergencies listed at the end.
- Don't create IAM users or access keys. If a page offers to "create access key", skip it.
- Record values straight into `terraform/org/terraform.tfvars` and
  `terraform/bootstrap/terraform.tfvars`. Both already exist with placeholders and are gitignored
  (`*.tfvars` in `.gitignore`). Never put the values into git, chat or shared screenshots.
  `sso_start_url` lives only in `~/.aws/config` (step 7 puts it there).

Values you will record:

| Name | Step | Used for |
|---|---|---|
| `management_account_id` | 1 | `terraform/bootstrap`, `terraform/org` |
| `identity_center_instance_arn` | 5 | `terraform/org` |
| `identity_store_id` | 5 | `terraform/org` |
| `sso_start_url` | 5 | `aws configure sso` |
| `admins_group_id` | 6 | `import` block for the group |
| `user_id` | 6 | `import` block for the user |
| `admin_permission_set_arn` | 6 | `import` block for the permission set |
| `organization_id` | 4 | `import` block for the organization |
| `default_scp_id` | 4 | `import` block for AWS's default SCP |
| `showcase_account_id` | 8 | `terraform/lakehouse`, profiles |

---

## Part 1: management account and first sign-in (before slice 1b)

### 0. Which sign-up you need

AWS now has two sign-ups. This project needs **Sign up for AWS (advanced)**, which creates a
normal account with a root user email and password. **Sign up for AWS (new)** signs you in with
an AWS Builder ID and works in "projects" inside an organization AWS manages for you; it doesn't
fit this design (see the S3 design doc, D8). If you landed in AWS Settings
(`settings.aws.com`) and "projects", you used the new one.

During the advanced sign-up AWS asks for: root email and account name, an email code, the root
password, an **account plan** (Free or Paid), contact details (choose **Business** for the LLC),
a payment card and a phone code. The AWS docs also list a Support plan choice; it may not appear.
If it doesn't, you are on **Basic** support (free), which is what this project needs.

Suggested values: root email `aws@<your domain>` (a dedicated, MFA-protected mailbox), account name
`<company>-management`.

### 1. Check the account you created

Sign in at <https://console.aws.amazon.com> choosing **Root user** and the root email.

1. Check the **account plan**. The Billing console doesn't always show it, so ask the Free Tier
   API from **CloudShell** (the `>_` icon in the console's top bar). The Free Tier API answers only in us-east-1, so
   the command names that region; this reads account data and creates nothing. CloudShell
   runs with your console session, so no access keys are involved:

   ```bash
   aws freetier get-account-plan-state --region us-east-1
   ```

   Look at `accountPlanType` (`FREE` or `PAID`).
   - **Paid plan:** good, go on.
   - **Free plan:** upgrade (**Upgrade plan**, then **Upgrade account**) before step 4. AWS
     Organizations needs the Paid plan.
2. Account menu (top right, your account name) shows the 12-digit **Account ID**. Record it as
   `management_account_id`.

Check: `accountPlanType` is `PAID`; you have the account id.

### 2. Lock the root user

1. Open the root user's **Security credentials** page: click your account name at the top right
   of the console and choose **Security credentials** from that drop-down (it is not on the
   **Account** page), or go straight to
   <https://console.aws.amazon.com/iam/home#/security_credentials>. The page title says
   **My security credentials (root user)**. Don't use **IAM → Root access management**: that
   manages member accounts' root users across an organization, and errors with "Organization is
   not in use" until step 4. Under **Multi-factor authentication (MFA)** choose
   **Assign MFA device**. A passkey or security key is best; an authenticator app is fine. AWS
   may already have asked you to do this at first sign-in; if so, check it's listed and go on.
2. **Sign out and sign back in as root, using the device you just added.** AWS only lets a
   session that signed in *with* MFA add more MFA devices; trying it in the session where you
   registered the first one fails with "please ensure that you are authenticated with an MFA
   device that is enabled for this user".
3. Assign a **second** MFA device as a backup (another passkey, or an authenticator app such as
   Okta Verify: choose **Authenticator app** and scan the QR code). Losing root MFA means a slow
   identity-verification recovery with AWS Support.
4. On the same page, **Access keys** must be empty. Never create one.

Check: two MFA devices listed, no access keys.

### 3. Let roles see billing

Account menu, **Account**. Scroll to **IAM user and role access to Billing information**, choose
**Edit**, tick **Activate IAM Access**, **Update**.

Without this, the Identity Center admin role you create in step 6 can't open the Billing console or
see the budget, even with AdministratorAccess.

Check: the section says IAM access is activated.

### 4. Create the organization

This creates **no new account**. An organization is a wrapper around accounts, and creating one
turns the account you are signed in to (the one from step 0) into its **management account**.
The project ends up with exactly two accounts:

| Account | Created by | When |
|---|---|---|
| `<company>-management` (this one) | you, at sign-up | already exists; becomes the management account here |
| `lakehouse-showcase` (member) | Terraform | slice 1b |

1. Open **AWS Organizations**, choose **Create an organization**, confirm. The confirmation's
   "This account will become the management account" means the account you are signed in to.
   Organizations are created with all features, which service control policies need.
   The console also applies AWS's **default security controls** (organizations created in the
   console since July 2026): it turns on service control policies and attaches an SCP to the root
   that denies `organizations:LeaveOrganization` and `account:CloseAccount` for member accounts.
   That overlaps the design's "deny leaving the organization" guardrail, so Terraform adopts it in
   slice 1b instead of creating a duplicate. In **Policies**, **Service control policies**, open
   that policy (not **FullAWSAccess**, which AWS attaches to everything and manages itself). The
   console shows its **ARN**, not a separate ID field. The ARN looks like
   `arn:aws:organizations::<management_account_id>:policy/o-xxxxxxxxxx/service_control_policy/p-xxxxxxxx`.
   Record the last segment (`p-xxxxxxxx`) as `default_scp_id`, and the `o-xxxxxxxxxx` segment
   as `organization_id` (Terraform adopts the organization itself by that ID).
2. Email verification happens only *if required*. AWS's docs say Organizations sends a
   verification email to the management account's address when it needs one; an address already
   verified at sign-up (the advanced sign-up asks for an email code) usually isn't asked again.
   If an email does arrive, click the link within 24 hours; if a banner appears, follow it. No
   email and no banner means nothing to do. Verification only gates *inviting existing* accounts,
   which this project never does; Terraform *creates* the member account.
3. Don't create a member account here. Terraform creates `lakehouse-showcase` in slice 1b so it
   stays in code.

Check: AWS Organizations lists one account, yours, marked as the management account, and no
verification banner.

### 5. Enable IAM Identity Center

IAM Identity Center is the service people sign in through instead of root. Its console has a
left-hand menu (**Dashboard**, **Users**, **Groups**, **Settings**, and under **Multi-account
permissions**: **AWS accounts**, **Permission sets**). **Dashboard** is the console's home page.

1. Region selector: **US West (Oregon) us-west-2**. Check it twice; this choice is permanent for
   Identity Center. Open **IAM Identity Center**.
2. Choose **Enable**. If a page offers **Instance configuration**, choose **Single-Region
   instance** (Multi-Region creates a KMS key that costs money, and the region SCP in slice 1b
   would block the second region). If it shows an **Enable multi-account permissions** toggle,
   leave it on. Some versions of the console show neither and enable straight away.
3. Check it worked. You land on the **Dashboard**, which shows an **IAM Identity Center setup**
   panel ("Confirm your identity source", "Manage permissions for multiple AWS accounts") and a
   **Settings summary** panel. Multi-account permissions are on if the left menu has
   **AWS accounts** and **Permission sets**. **Permission sets** is empty for now; step 6 fills
   it. Nothing on the setup panel needs clicking.
4. Identity source: nothing to change. The default, **Identity Center directory**, means users
   and passwords are kept in Identity Center itself (the alternative is an outside provider such
   as Okta or Google Workspace). To see it, open **Settings**, tab **Identity source**; it says
   **Identity Center directory**. The **Confirm identity source** button on the dashboard only
   takes you there.
5. **Settings**, **Details**: record **Instance ARN** (`arn:aws:sso:::instance/ssoins-...`) as
   `identity_center_instance_arn` and **Identity store ID** (`d-...`) as `identity_store_id`.
6. Record the **AWS access portal URL** as `sso_start_url`. It is in the **Settings summary**
   panel on the Dashboard (and on **Settings**, **Identity source**). It looks like
   `https://d-xxxxxxxxxx.awsapps.com/start` or `https://ssoins-xxxxxxxxxxxxxxxx.portal.us-west-2.app.aws`;
   either form works. The access portal is the web page where Identity Center users sign in and
   see the accounts and roles they may use. From step 6 on it replaces signing in as root, and
   `aws configure sso` asks for this URL in step 7.

AWS recommends running Identity Center day-to-day from a delegated administrator member account.
This design keeps it in the management account (two accounts, one person, ADR 0009); revisit if
more people or accounts join.

Check: the Settings summary shows region **us-west-2**; three values recorded.

### 6. Your user, the `admins` group and the admin permission set

**MFA for users.** **Settings**, **Authentication** tab, **Multi-factor authentication**,
**Configure**:

- Prompt users for MFA: **Every time they sign in (always-on)**.
- Users can authenticate with: **Security keys and built-in authenticators** and
  **Authenticator apps**.
- If a user does not yet have a registered MFA device: **Require them to register an MFA device
  at sign in**.

Save.

**Group.** **Groups**, **Create group**, name `admins`, description `Project administrators`.
Open it and record **Group ID** (a UUID) as `admins_group_id`.

**User.** **Users**, **Add user**:

- Username: a short login name (e.g. your first name). Password: **Send an email to this user with
  password setup instructions**. Email: an address that is *not* a root email, e.g.
  `aws+sso@<your domain>`.
- First and last name, **Next**, add to `admins`, **Next**, **Add user**.
- Open the user and record **User ID** (a UUID) as `user_id`.
- In the email, choose **Accept invitation**, set a password, and register MFA when prompted.

**Permission set.** **Permission sets**, **Create permission set**, **Predefined permission set**,
**AdministratorAccess**, **Next**. Keep the name `AdministratorAccess`, set **Session duration**
to **8 hours**, **Next**, **Create**. Open it and record its **ARN**
(`arn:aws:sso:::permissionSet/ssoins-.../ps-...`) as `admin_permission_set_arn`.

**Assignment.** **AWS accounts**, tick the management account, **Assign users or groups**,
**Groups** tab, select `admins`, **Next**, select `AdministratorAccess`, **Next**, **Submit**.
Wait until it shows as provisioned.

Check: open `sso_start_url` in a private window, sign in as your user (password + MFA). The portal
lists the management account with **AdministratorAccess**, and the link opens the console.

### 7. The `lhs-mgmt-admin` CLI profile

```bash
aws configure sso --profile lhs-mgmt-admin
```

| Prompt | Answer |
|---|---|
| SSO session name (Recommended) | `lhs` |
| SSO start URL | your `sso_start_url` |
| SSO region | `us-west-2` |
| SSO registration scopes | press Enter (`sso:account:access`) |

A browser opens: sign in if asked and choose **Allow access**. Back in the terminal, pick the
management account and `AdministratorAccess`, default region `us-west-2`, output `json`. If it asks
for a profile name, enter `lhs-mgmt-admin`.

The CLI also has `aws login`, which AWS's sign-up page suggests. It is for signing in with
console credentials; this project uses Identity Center profiles instead, so ignore it.

Check:

```bash
aws sso login --sso-session lhs
aws sts get-caller-identity --profile lhs-mgmt-admin
```

`Arn` must look like
`arn:aws:sts::<management_account_id>:assumed-role/AWSReservedSSO_AdministratorAccess_<hash>/<username>`,
**not** `...:root`. Sign out of the root session in the browser. Check that every placeholder in
`terraform/bootstrap/terraform.tfvars` and `terraform/org/terraform.tfvars` is replaced, including
the two email addresses.

Hand back to the agent: slice 1b can start.

---

## Part 2: member account profiles (after slice 1b is applied)

Do this once `terraform apply` in `terraform/org` has created the `lakehouse-showcase` member
account, created the `ReadOnlyAccess` permission set and assigned both permission sets to `admins`.

### 8. Find the member account

1. In the access portal or **AWS Organizations**, find `lakehouse-showcase` and record its
   Account ID as `showcase_account_id`. Put it in `terraform/lakehouse/terraform.tfvars`.
2. The member account's root user has no password, and the SCP denies root there. Leave it that
   way; don't use "forgot password" on it.

Check: after signing out of the portal and back in, it lists both accounts, and under
`lakehouse-showcase` shows `AdministratorAccess` and `ReadOnlyAccess`.

### 9. Admin and read-only profiles

```bash
aws configure sso --profile lhs-showcase-admin
aws configure sso --profile lhs-showcase-readonly
```

For each, type `lhs` at **SSO session name** to reuse the session, choose **lakehouse-showcase**,
then `AdministratorAccess` (admin profile) or `ReadOnlyAccess` (read-only profile). Region
`us-west-2`, output `json`.

### 10. Simulator profile (after slice 2)

This profile assumes `lhs-simulator-writer` on top of the SSO session, so uploads run with exactly
the permissions Airflow will have. The role exists once `terraform/lakehouse` is applied
(slice 2). Add to `~/.aws/config`:

```ini
[profile lhs-simulator]
role_arn = arn:aws:iam::<showcase_account_id>:role/lhs-simulator-writer
source_profile = lhs-showcase-admin
region = us-west-2
```

Check, after `aws sso login --sso-session lhs`:

```bash
aws sts get-caller-identity --profile lhs-mgmt-admin         # AdministratorAccess, management account
aws sts get-caller-identity --profile lhs-showcase-admin     # AdministratorAccess, member account
aws sts get-caller-identity --profile lhs-showcase-readonly  # ReadOnlyAccess, member account
aws sts get-caller-identity --profile lhs-simulator          # assumed-role/lhs-simulator-writer
```

None should show `:root`.

### 11. Lake Formation administrator (once, before phase 3's slice 3)

`terraform/lakehouse` creates an LF-Tag, Lake Formation grants and opt-ins for `lhs_gold_pii`
(ADR 0039), and only a data lake administrator may. The account's Lake Formation settings are
not a Terraform resource: the provider's delete of `aws_lakeformation_data_lake_settings`
empties the "IAM only" defaults for new databases and tables, so a `destroy` would leave every
later database governed by Lake Formation. This setting is set once and survives every destroy,
like the account itself.

1. Sign in to the console with **AdministratorAccess** on `lakehouse-showcase`, region
   **us-west-2**, and open **AWS Lake Formation**.
2. If a **Welcome to Lake Formation** dialog appears, choose **Add myself** and **Get started**.
   Otherwise: **Permissions**, **Administrative roles and tasks**, **Data lake
   administrators**, **Add**, choose the `AWSReservedSSO_AdministratorAccess_...` role,
   **Confirm**.
3. Change nothing else. In particular, don't untick **Use only IAM access control for new
   databases** or **for new tables** under **Data Catalog settings**: every phase relies on them
   (`IAM_ALLOWED_PRINCIPALS`), and only `lhs_gold_pii`'s prefix is meant to use Lake Formation.
4. Check, with the read-only profile:

   ```bash
   aws lakeformation get-data-lake-settings --profile lhs-showcase-readonly --region us-west-2
   ```

   `DataLakeAdmins` lists the AdministratorAccess role, and both `Create...DefaultPermissions`
   still grant `ALL` to `IAM_ALLOWED_PRINCIPALS`.

### 12. The agent's profile and its model (once, before phase 4's slice 3)

The agent (`agent/`, ADRs 0044-0045) runs on the laptop as `lhs-agent`, which exists once
`terraform/lakehouse` is applied. Add to `~/.aws/config`, like `lhs-dbt`:

```ini
[profile lhs-agent]
role_arn = arn:aws:iam::<showcase_account_id>:role/lhs-agent
source_profile = lhs-showcase-admin
region = us-west-2
```

Claude Opus 5.5 is an AWS Marketplace product on Bedrock. There is no use-case form for it
(that applies only to Anthropic models before Claude Opus 4.7), but the first call in the account
starts the Marketplace subscription, which needs Marketplace permissions `lhs-agent`
deliberately lacks, and a valid payment method on the account. Make that first call once, as
admin, after the region SCP's Bedrock exception is applied (`terraform/org`, phase 4 D3):

```bash
aws bedrock-runtime converse --profile lhs-showcase-admin --region us-west-2 \
    --model-id us.anthropic.claude-opus-5-5 --inference-config maxTokens=64 \
    --messages '[{"role":"user","content":[{"text":"Reply with OK."}]}]'
```

It costs well under a cent. The subscription can take up to 15 minutes to settle; until then
calls may fail with `AccessDeniedException`. It is account-level, so it survives every `destroy`
of `terraform/lakehouse`.

On 2026-12-08 the first call did not create the agreement. If
`aws bedrock get-foundation-model-availability --model-id anthropic.claude-opus-5-5` still shows
`agreementAvailability` `NOT_AVAILABLE`, create it explicitly, as admin:

```bash
aws bedrock list-foundation-model-agreement-offers --profile lhs-showcase-admin \
    --region us-west-2 --model-id anthropic.claude-opus-5-5   # note the offerToken
aws bedrock create-foundation-model-agreement --profile lhs-showcase-admin \
    --region us-west-2 --model-id anthropic.claude-opus-5-5 --offer-token <offerToken>
```

If calls still fail with "`anthropic.claude-opus-5-5` is not available for this account", check
the quota. A new account can have 0 tokens per minute applied for newer Claude models:

```bash
aws service-quotas get-service-quota --profile lhs-showcase-readonly --region us-west-2 \
    --service-code bedrock --quota-code L-A4430697   # cross-region, Opus 5.5
```

An applied value of 0 needs an AWS Support case (Service limit increase, Amazon Bedrock,
us-west-2, the quota above) asking for the default. This account was found that way on
2026-12-08, and AWS declined the increase, so the agent uses **Claude Sonnet 4.6**
(`anthropic.claude-sonnet-4-6`, ADR 0044's amendment). Models before Claude Opus 4.7 need
Anthropic's use-case form, once per account. The console no longer has the Playground that
showed it, and the Workbench runs prompts without it, but the API refuses with "Model use case
details have not been submitted for this account". So submit it through the API, as admin. The
field names are from the Bedrock user guide, "Request access to models"; `intendedUsers` is
`0` internal, `1` external or `2` both:

```bash
cat > /tmp/ftu.json <<'JSON'
{"companyName": "<company>", "companyWebsite": "<https://...>", "intendedUsers": "0",
 "industryOption": "Technology", "otherIndustryOption": "",
 "useCases": "Personal portfolio project: a read-only analytics agent that answers questions with SQL over a small, simulated dataset in our own AWS account. No end users, no customer data."}
JSON
aws bedrock put-use-case-for-model-access --profile lhs-showcase-admin --region us-west-2 \
    --form-data fileb:///tmp/ftu.json
aws bedrock get-use-case-for-model-access --profile lhs-showcase-readonly --region us-west-2
```

Then create the agreement as above, with `--model-id anthropic.claude-sonnet-4-6`. Until the
form is in, `create-foundation-model-agreement` fails with "You have not filled out the request
form". Afterwards the agreement shows `PENDING` for a while, then `AVAILABLE`.

Then check the agent's own access:

```bash
aws sts get-caller-identity --profile lhs-agent   # assumed-role/lhs-agent
cd agent && uv run agent tools list_tables
```

---

## If something goes wrong

- **The CLI says the token or session expired:** run `aws sso login --sso-session lhs`. The sign-in
  lasts as long as the access portal session (8 hours by default); role credentials last the
  permission set's session duration (8 hours for these).
- **Identity Center enabled in the wrong region:** **Settings**, **Management**, delete the
  instance, then enable it in us-west-2. Do it before creating users.
- **You lost your user's MFA device:** sign in as root (with root MFA), **IAM Identity Center**,
  **Users**, your user, **MFA devices**, remove it; you'll register a new one at next sign-in. This
  is one of the two reasons to use root.
- **You lost the root MFA devices:** use the backup device from step 2. Without one, use the
  "Troubleshoot MFA" link on the root sign-in page, which verifies the root email and phone.
- **`lhs-simulator` says "The security token included in the request is invalid" after
  `terraform/lakehouse` was destroyed and rebuilt:** the CLI cached a session for the old
  `lhs-simulator-writer` role, and a recreated role doesn't accept old sessions even with the same
  name. Delete the cached role sessions with `rm ~/.aws/cli/cache/*.json` (your SSO login lives in
  `~/.aws/sso/cache` and isn't affected) and run the command again.
- **Never fix a problem by creating an IAM user or access key.** Ask in chat instead.
