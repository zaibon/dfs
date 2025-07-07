package namespace

import (
	"errors"
	"fmt"
	"path"
	"strings"
	"sync"

	"github.com/zaibon/dfs/metadata/types"
)

type Attributes struct {
	WriteLock bool
	// Placeholder for future file attributes (e.g., permissions, timestamps)
}

type Inode struct {
	Name       string
	IsDir      bool
	Children   map[string]*Inode // Only valid if IsDir
	Chunks     []types.ChunkID   // Only valid if !IsDir
	Attributes Attributes
}

func (i *Inode) AddChunks(chunkID ...types.ChunkID) {
	i.Chunks = append(i.Chunks, chunkID...)
}

type Tree struct {
	root *Inode
	lock sync.RWMutex
}

// NewTree initializes a new namespace tree with a root directory
func NewTree() *Tree {
	return &Tree{
		root: &Inode{
			Name:     "/",
			IsDir:    true,
			Children: make(map[string]*Inode),
		},
	}
}

// CreateFile creates a file at the given path
func (t *Tree) CreateFile(filePath string) (*Inode, error) {
	t.lock.Lock()
	defer t.lock.Unlock()

	filePath = path.Clean(filePath)
	if filePath == "/" {
		return nil, errors.New("cannot create file at root")
	}

	parts := filterEmpty(strings.Split(filePath, "/"))
	if len(parts) == 0 {
		return nil, errors.New("invalid path")
	}

	parent := t.root
	for i := 0; i < len(parts)-1; i++ {
		part := parts[i]
		child, exists := parent.Children[part]
		if !exists {
			// create missing directory
			child = &Inode{
				Name:     part,
				IsDir:    true,
				Children: make(map[string]*Inode),
				Attributes: Attributes{
					WriteLock: false, // Default to no write lock
				},
			}
			parent.Children[part] = child
		} else if !child.IsDir {
			return nil, errors.New("parent component is not a directory")
		}
		parent = child
	}
	name := parts[len(parts)-1]
	if _, exists := parent.Children[name]; exists {
		return nil, errors.New("file already exists")
	}

	inode := &Inode{
		Name:   name,
		IsDir:  false,
		Chunks: []types.ChunkID{},
		Attributes: Attributes{
			WriteLock: true,
		},
	}

	parent.Children[name] = inode

	return inode, nil
}

func (t *Tree) FinalizeWrite(filePath string) error {
	t.lock.Lock()
	defer t.lock.Unlock()

	inode, err := t.traverse(filePath)
	if err != nil {
		return err
	}
	if inode.IsDir {
		return errors.New("path is a directory")
	}
	inode.Attributes.WriteLock = false // Release write lock

	return nil
}

func (t *Tree) DeleteFile(filePath string) ([]types.ChunkID, error) {
	t.lock.Lock()
	defer t.lock.Unlock()

	inode, err := t.traverse(filePath)
	if err != nil {
		return nil, fmt.Errorf("failed to traverse to file: %w", err)
	}

	chunks := make([]types.ChunkID, len(inode.Chunks))
	copy(chunks, inode.Chunks)

	parent, _, err := t.traverseToParent(filePath)
	if err != nil {
		return nil, fmt.Errorf("failed to traverse to parent: %w", err)
	}
	if !parent.IsDir {
		return nil, errors.New("file parent should be a directory")
	}

	delete(parent.Children, inode.Name)

	return chunks, nil
}

// GetFileChunks returns a copy of the chunk IDs for a file
func (t *Tree) GetFileChunks(filePath string) ([]types.ChunkID, error) {
	t.lock.RLock()
	defer t.lock.RUnlock()

	n, err := t.traverse(filePath)
	if err != nil {
		return nil, err
	}
	if n.IsDir {
		return nil, errors.New("path is a directory")
	}
	chunks := make([]types.ChunkID, len(n.Chunks))
	copy(chunks, n.Chunks)
	return chunks, nil
}

// ListDir lists the names of children in a directory
func (t *Tree) ListDir(filePath string) ([]string, error) {
	t.lock.RLock()
	defer t.lock.RUnlock()

	n, err := t.traverse(filePath)
	if err != nil {
		return nil, err
	}
	if !n.IsDir {
		return nil, errors.New("path is not a directory")
	}
	names := make([]string, 0, len(n.Children))
	for name := range n.Children {
		names = append(names, name)
	}
	return names, nil
}

// Helper: traverse to the inode at path
func (t *Tree) traverse(filePath string) (*Inode, error) {
	if filePath == "/" {
		return t.root, nil
	}
	parts := filterEmpty(strings.Split(path.Clean(filePath), "/"))
	n := t.root
	for _, part := range parts {
		if !n.IsDir {
			return nil, errors.New("not a directory in path")
		}
		child, ok := n.Children[part]
		if !ok {
			return nil, errors.New("path does not exist")
		}
		n = child
	}
	return n, nil
}

// Helper: traverse to parent dir and return (parent, leaf, error)
func (t *Tree) traverseToParent(filePath string) (*Inode, string, error) {
	filePath = path.Clean(filePath)
	if filePath == "/" {
		return nil, "", errors.New("cannot create file at root")
	}
	parts := filterEmpty(strings.Split(filePath, "/"))
	if len(parts) == 0 {
		return nil, "", errors.New("invalid path")
	}
	parentPath := "/" + strings.Join(parts[:len(parts)-1], "/")
	name := parts[len(parts)-1]
	parent, err := t.traverse(parentPath)
	if err != nil {
		return nil, "", err
	}
	if !parent.IsDir {
		return nil, "", errors.New("parent is not a directory")
	}
	return parent, name, nil
}

func filterEmpty(parts []string) []string {
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}
