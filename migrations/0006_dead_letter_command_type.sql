-- The ledger receives two commands since the withdraw command exists, and a
-- refused payload of one can look like a refused payload of the other. The
-- column names which command was refused, from the coordinates the frame was
-- consumed on.
--
-- The default stays: a 1.0.x replica still running during a rollout inserts
-- without naming the column, and it only ever consumes the deliver command.
-- Every row written before this migration is a deliver command too.
ALTER TABLE dead_letters
    ADD COLUMN command_type TEXT NOT NULL DEFAULT 'notification.deliver';

CREATE INDEX dead_letters_command_type_idx ON dead_letters (command_type);
