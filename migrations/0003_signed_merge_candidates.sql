-- Rebuild unsigned candidates, including interrupted landings that recovery returns to 'built'.
-- Keep each journal's state and SHA so recovery can still settle a ref move that already happened.
UPDATE queue SET base = '' WHERE state IN ('built', 'landing');
