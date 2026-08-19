package model

// Page is a single cursor-paginated result set.
type Page[T any] struct {
	Items      []T
	NextCursor string
	HasMore    bool
	Limit      int
}
