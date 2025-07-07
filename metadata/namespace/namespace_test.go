package namespace

import (
	"testing"
)

func TestNewTreeRoot(t *testing.T) {
	tree := NewTree()
	if tree.root == nil {
		t.Fatal("root should not be nil")
	}
	if !tree.root.IsDir {
		t.Error("root should be a directory")
	}
	if tree.root.Name != "/" {
		t.Errorf("root name should be '/', got %q", tree.root.Name)
	}
}

func TestCreateFileAndGetFileChunks(t *testing.T) {
	tree := NewTree()
	// Create /foo
	_, err := tree.CreateFile("/foo")
	if err != nil {
		t.Fatalf("CreateFile failed: %v", err)
	}
	// Should not allow duplicate
	_, err = tree.CreateFile("/foo")
	if err == nil {
		t.Error("expected error for duplicate file creation")
	}
	// Get chunks (should be empty)
	chunks, err := tree.GetFileChunks("/foo")
	if err != nil {
		t.Fatalf("GetFileChunks failed: %v", err)
	}
	if len(chunks) != 0 {
		t.Errorf("expected 0 chunks, got %d", len(chunks))
	}
}

func TestCreateFileMissingParent(t *testing.T) {
	tree := NewTree()
	// /bar does not exist as a directory
	_, err := tree.CreateFile("/bar/baz")
	if err != nil {
		t.Error("expected no error for missing parent directory")
	}
	files, err := tree.ListDir("/bar")
	if err != nil {
		t.Fatalf("ListDir failed: %v", err)
	}
	if len(files) != 1 || files[0] != "baz" {
		t.Errorf("expected 1 file 'baz', got %v", files)
	}
}

func TestListDir(t *testing.T) {
	tree := NewTree()
	// Create /foo and /bar
	tree.root.Children["foo"] = &Inode{Name: "foo", IsDir: false}
	tree.root.Children["bar"] = &Inode{Name: "bar", IsDir: false}
	names, err := tree.ListDir("/")
	if err != nil {
		t.Fatalf("ListDir failed: %v", err)
	}
	if len(names) != 2 {
		t.Errorf("expected 2 children, got %d", len(names))
	}
}

func TestListDirNotDir(t *testing.T) {
	tree := NewTree()
	tree.root.Children["foo"] = &Inode{Name: "foo", IsDir: false}
	_, err := tree.ListDir("/foo")
	if err == nil {
		t.Error("expected error for ListDir on file")
	}
}

func TestGetFileChunksNotFile(t *testing.T) {
	tree := NewTree()
	_, err := tree.GetFileChunks("/")
	if err == nil {
		t.Error("expected error for GetFileChunks on directory")
	}
}
func TestCreateFileAtRoot(t *testing.T) {
	tree := NewTree()
	_, err := tree.CreateFile("/")
	if err == nil {
		t.Error("expected error when creating a file at the root")
	}
}

func TestCreateFileWithInvalidPath(t *testing.T) {
	tree := NewTree()
	_, err := tree.CreateFile("///")
	if err == nil {
		t.Error("expected error for invalid path")
	}
}

func TestCreateFileWithNonDirParent(t *testing.T) {
	tree := NewTree()
	// Create /foo as a file
	_, err := tree.CreateFile("/foo")
	if err != nil {
		t.Fatalf("initial CreateFile failed: %v", err)
	}
	// Try to create /foo/bar, where /foo is a file
	_, err = tree.CreateFile("/foo/bar")
	if err == nil {
		t.Error("expected error when a parent component is a file")
	}
}

func TestCreateFileSuccess(t *testing.T) {
	tree := NewTree()
	path := "/a/b/c"
	inode, err := tree.CreateFile(path)
	if err != nil {
		t.Fatalf("CreateFile failed: %v", err)
	}
	if inode == nil {
		t.Fatal("returned inode should not be nil")
	}
	if inode.Name != "c" {
		t.Errorf("expected inode name 'c', got %q", inode.Name)
	}
	if inode.IsDir {
		t.Error("expected inode to be a file, not a directory")
	}
	if !inode.Attributes.WriteLock {
		t.Error("expected new file to have a write lock")
	}

	// Verify the file exists via traversal
	retrieved, err := tree.traverse(path)
	if err != nil {
		t.Fatalf("traverse failed: %v", err)
	}
	if retrieved != inode {
		t.Error("traversed inode does not match created inode")
	}
}

func TestDeleteFileSuccess(t *testing.T) {
	tree := NewTree()
	// Create /a/b
	_, err := tree.CreateFile("/a/b")
	if err != nil {
		t.Fatalf("CreateFile failed: %v", err)
	}

	// Delete /a/b
	_, err = tree.DeleteFile("/a/b")
	if err != nil {
		t.Fatalf("DeleteFile failed: %v", err)
	}

	// Verify /a/b is gone
	_, err = tree.traverse("/a/b")
	if err == nil {
		t.Error("expected error traversing to deleted file, but got none")
	}

	// Verify parent directory /a is now empty
	files, err := tree.ListDir("/a")
	if err != nil {
		t.Fatalf("ListDir failed: %v", err)
	}
	if len(files) != 0 {
		t.Errorf("expected directory /a to be empty, but got %d files", len(files))
	}
}

func TestDeleteFileNotExist(t *testing.T) {
	tree := NewTree()
	_, err := tree.DeleteFile("/non/existent/file")
	if err == nil {
		t.Error("expected error when deleting a non-existent file")
	}
}

func TestDeleteFileOnDirectory(t *testing.T) {
	tree := NewTree()
	// Create /a/b, which also creates directory /a
	_, err := tree.CreateFile("/a/b")
	if err != nil {
		t.Fatalf("CreateFile failed: %v", err)
	}

	// DeleteFile should be able to delete a directory as well
	_, err = tree.DeleteFile("/a")
	if err != nil {
		t.Fatalf("DeleteFile on directory failed: %v", err)
	}

	// Verify /a is gone
	_, err = tree.traverse("/a")
	if err == nil {
		t.Error("expected error traversing to deleted directory, but got none")
	}
}

func TestDeleteFileRoot(t *testing.T) {
	tree := NewTree()
	_, err := tree.DeleteFile("/")
	if err == nil {
		t.Error("expected error when trying to delete the root directory")
	}
}

func TestDeleteFileWithNonDirParent(t *testing.T) {
	tree := NewTree()
	// Create /foo as a file
	_, err := tree.CreateFile("/foo")
	if err != nil {
		t.Fatalf("CreateFile failed: %v", err)
	}

	// Try to delete /foo/bar, where /foo is a file, not a directory
	_, err = tree.DeleteFile("/foo/bar")
	if err == nil {
		t.Error("expected error when parent component of path to delete is a file")
	}
}
