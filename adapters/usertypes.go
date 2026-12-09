package adapters

import "context"

// User-defined types (#304). A PostgreSQL column's type can be one the
// database defines: a domain, an enum, a composite or a range. A
// PostgreSQL-family target keeps the column's type as written, so when the
// adapters (not pg_dump) make the target schema, those types must be made
// there first, dependencies before the types that use them.

// UserType is a type to create on the target, with the statement that
// creates it.
type UserType struct {
	// Schema is the type's schema, empty for the source's own one (the
	// type is then named bare, as its columns are).
	Schema string
	// Name is the SQL name, quoted and qualified as Schema says.
	Name string
	// Create is the CREATE DOMAIN / CREATE TYPE statement.
	Create string
}

// UserTypeSource is implemented by sources that can list the user-defined
// types the columns of tables use, and what those types use in turn, in
// the order to create them.
type UserTypeSource interface {
	UserTypes(ctx context.Context, tables []string) ([]UserType, error)
}

// UserTypeCreator is implemented by targets that can create those types.
type UserTypeCreator interface {
	// CreateUserTypes creates, in order, each type the target doesn't
	// have yet; one it has is left as it is.
	CreateUserTypes(ctx context.Context, types []UserType) error
}
