-- First create the group phi_readers (Settings > Identity and access > Groups)
CREATE OR REPLACE FUNCTION provider_cost.silver.mask_member(member_id STRING)
RETURNS STRING
RETURN CASE WHEN is_account_group_member('phi_readers') THEN member_id ELSE 'MASKED' END;

ALTER TABLE provider_cost.silver.claims
ALTER COLUMN member_id SET MASK provider_cost.silver.mask_member;

-- Not in the group: MASKED. In the group: real values.
SELECT claim_id, member_id FROM provider_cost.silver.claims LIMIT 5;

-- To remove:
-- ALTER TABLE provider_cost.silver.claims ALTER COLUMN member_id DROP MASK;
