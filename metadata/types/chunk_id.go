package types

import "github.com/google/uuid"

type ChunkID = uuid.UUID

func NewChunkID() ChunkID {
	id, err := uuid.NewV7()
	if err != nil {
		panic("failed to generate chunk ID: " + err.Error())
	}
	return ChunkID(id)
}

func ParseChunkID(s string) (ChunkID, error) {
	id, err := uuid.Parse(s)
	if err != nil {
		return ChunkID{}, err
	}
	return ChunkID(id), nil
}
