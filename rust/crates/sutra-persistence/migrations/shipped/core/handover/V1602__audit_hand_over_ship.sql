-- The shipper of a store reads the rows of every deployment in the order of their ids. It says so for its own transaction;
-- every other statement sees the rows of its deployment alone. The comparison is inside the sub-select: it is then computed once,
-- and the planner does not take it for a filter that few rows pass.
CREATE POLICY audit_hand_over_ship ON audit_hand_over
  USING ((SELECT current_setting('sutra.audit_hand_over', true) = 'all'));
