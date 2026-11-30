// Copyright 2015 - 2017 Ka-Hing Cheung
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package internal

import (
	"fmt"
	"strings"
	"syscall"
	"time"

	"github.com/aws/aws-sdk-go/aws"

	"github.com/hanwen/go-fuse/v2/fuse"
)

func hasCharLtSlash(inp string) bool {
	for _, c := range inp {
		if c < '/' {
			return true
		}
	}
	return false
}

// Gets the name of the blob/prefix from a full cloud path.
// See TestCloudPathToName for examples.
func cloudPathToName(inp string) string {
	inp = strings.TrimRight(inp, "/")
	split := strings.Split(inp, "/")
	return split[len(split)-1]
}

// Returns true if the last prefix's name or last item's name from the given
// ListBlobsOutput has a character less than '/'
// See TestShouldFetchNextListBlobsPage for examples.
func shouldFetchNextListBlobsPage(resp *ListBlobsOutput) bool {
	if !resp.IsTruncated {
		// There is no next page.
		return false
	}
	numPrefixes := len(resp.Prefixes)
	numItems := len(resp.Items)
	if numPrefixes > 0 &&
		hasCharLtSlash(cloudPathToName(*resp.Prefixes[numPrefixes-1].Prefix)) {
		return true
	} else if numItems > 0 &&
		hasCharLtSlash(cloudPathToName(*resp.Items[numItems-1].Key)) {
		return true
	}
	return false
}

func listBlobsSafe(cloud StorageBackend, param *ListBlobsInput) (*ListBlobsOutput, error) {
	res, err := listBlobsWrapper(cloud, param)
	if err != nil {
		return nil, err
	}

	for shouldFetchNextListBlobsPage(res) {
		nextReq := &ListBlobsInput{
			// Inherit Prefix, Delimiter, MaxKeys from original request.
			Prefix:    param.Prefix,
			Delimiter: param.Delimiter,
			MaxKeys:   param.MaxKeys,
			// Get the continuation token from the result.
			ContinuationToken: res.NextContinuationToken,
		}
		nextRes, err := listBlobsWrapper(cloud, nextReq)
		if err != nil {
			return nil, err
		}

		res = &ListBlobsOutput{
			// Add new items and prefixes.
			Prefixes: append(res.Prefixes, nextRes.Prefixes...),
			Items:    append(res.Items, nextRes.Items...),
			// Inherit NextContinuationToken, IsTruncated from nextRes.
			NextContinuationToken: nextRes.NextContinuationToken,
			IsTruncated:           nextRes.IsTruncated,
			// We no longer have a single request. This is composite request. Concatenate
			// new request id to exiting.
			RequestID: res.RequestID + ", " + nextRes.RequestID,
		}
	}
	return res, nil
}

// Both in s3 and azure, it is possible that when we call listPrefix with limit=N, we might get a
// result whose size is smaller than N, but still has a continuation token. This behaviour does not
// hurt when we are listing the fuse files under a directory. But when doing dir checks i.e.
// 1) testing if the given path is a directory 2) if a given directory is empty, this can make
// goofys wrongly think a directory is empty or a given prefix is not a directory.
//
// If the backend returns less items than requested and has a continuation token, this will use the
// continuation token to fetch more items.
func listBlobsWrapper(cloud StorageBackend, param *ListBlobsInput) (*ListBlobsOutput, error) {
	targetNumElements := NilUint32(param.MaxKeys)
	ret, err := cloud.ListBlobs(param)
	if targetNumElements == 0 {
		// If MaxKeys is not specified (or is 0), we don't need any of the following special handling.
		return ret, err
	} else if err != nil {
		return nil, err
	}

	for {
		curNumElements := uint32(len(ret.Prefixes) + len(ret.Items))
		if curNumElements >= targetNumElements {
			break // We got all we want. Nothing else to do.
		} else if ret.NextContinuationToken == nil {
			break // We got all blobs under the prefix.
		}

		internalResp, err := cloud.ListBlobs(&ListBlobsInput{
			Prefix:            param.Prefix,
			Delimiter:         param.Delimiter,
			MaxKeys:           PUInt32(targetNumElements - curNumElements),
			ContinuationToken: ret.NextContinuationToken,
			// We will not set StartAfter for page requests. Only the first request might have it.
		})
		if err != nil {
			return nil, err
		}

		ret = &ListBlobsOutput{
			Prefixes:              append(ret.Prefixes, internalResp.Prefixes...),
			Items:                 append(ret.Items, internalResp.Items...),
			NextContinuationToken: internalResp.NextContinuationToken,
			IsTruncated:           internalResp.IsTruncated,
			RequestID:             internalResp.RequestID,
		}
	}
	return ret, nil
}

func (in *Inode) renameChildren(cloud StorageBackend, prefix string,
	newParent *Inode, newPrefix string) (err error) {

	var copied []string
	var res *ListBlobsOutput

	for {
		param := ListBlobsInput{
			Prefix: &prefix,
		}
		if res != nil {
			param.ContinuationToken = res.NextContinuationToken
		}

		// No need to call listBlobsSafe here because we are reading the results directly
		// unlike ReadDir which reads the results and stores it in dir object.
		res, err = cloud.ListBlobs(&param)
		if err != nil {
			return
		}

		if len(res.Items) == 0 {
			return
		}

		if copied == nil {
			copied = make([]string, 0, len(res.Items))
		}

		// after the server side copy, we want to delete all the files
		// using multi-delete, which is capped to 1000 on aws. If we
		// are going to make an arbitrary limit that sounds like a
		// good one (and we want to have an arbitrary limit because we
		// don't want to rename a million objects here)
		total := len(copied) + len(res.Items)
		if total > 1000 || total == 1000 && res.IsTruncated {
			return syscall.E2BIG
		}

		// say dir is "/a/dir" and it has "1", "2", "3", and we are
		// moving it to "/b/" items will be a/dir/1, a/dir/2, a/dir/3,
		// and we will copy them to b/1, b/2, b/3 respectively
		for _, i := range res.Items {
			key := (*i.Key)[len(prefix):]

			// TODO: coordinate with underlining copy and do this in parallel
			_, err = cloud.CopyBlob(&CopyBlobInput{
				Source:       *i.Key,
				Destination:  newPrefix + key,
				Size:         &i.Size,
				ETag:         i.ETag,
				StorageClass: i.StorageClass,
			})
			if err != nil {
				return err
			}

			copied = append(copied, *i.Key)
		}

		if !res.IsTruncated {
			break
		}
	}

	s3Log.Debugf("rename copied %v", copied)
	_, err = cloud.DeleteBlobs(&DeleteBlobsInput{Items: copied})
	return err
}

func (in *Inode) LookUp(name string) (inode *Inode, err error) {
	in.logFuse("Inode.LookUp", name)

	inode, err = in.LookUpInodeMaybeDir(name, in.getChildName(name))
	if err != nil {
		return nil, err
	}

	return
}

func (in *Inode) getChildName(name string) string {
	if in == in.fs.root {
		return name
	} else {
		return fmt.Sprintf("%v/%v", *in.FullName(), name)
	}
}

func (in *Inode) createObject(
	name string, metadata fuse.Caller) (inode *Inode, fh *FileHandle) {

	in.logFuse("Create", name)

	fs := in.fs

	in.mu.Lock()
	defer in.mu.Unlock()

	now := time.Now()
	inode = NewInode(fs, in, &name)
	inode.Attributes = InodeAttributes{
		Size:  0,
		Mtime: now,
	}

	fh = NewFileHandle(inode, metadata)
	fh.poolHandle = fs.bufferPool
	fh.dirty = true
	inode.fileHandles = 1

	in.touch()

	return
}

func (in *Inode) MkDir(
	name string) (inode *Inode, err error) {

	in.logFuse("MkDir", name)

	fs := in.fs

	cloud, key := in.cloud()
	key = appendChildName(key, name)
	if !cloud.Capabilities().DirBlob {
		key += "/"
	}
	params := &PutBlobInput{
		Key:     key,
		Body:    nil,
		DirBlob: true,
	}

	_, err = cloud.PutBlob(params)
	if err != nil {
		return
	}

	in.mu.Lock()
	defer in.mu.Unlock()

	inode = NewInode(fs, in, &name)
	inode.ToDir()
	inode.touch()
	inode.dir.DirTime = time.Now()
	if in.Attributes.Mtime.Before(inode.Attributes.Mtime) {
		in.Attributes.Mtime = inode.Attributes.Mtime
	}

	return
}

func appendChildName(in, child string) string {
	if len(in) != 0 {
		in += "/"
	}
	return in + child
}

func (in *Inode) isEmptyDir(fs *Goofys, name string) (isDir bool, err error) {
	cloud, key := in.cloud()
	key = appendChildName(key, name) + "/"

	resp, err := listBlobsWrapper(cloud, &ListBlobsInput{
		Delimiter: aws.String("/"),
		MaxKeys:   PUInt32(2),
		Prefix:    &key,
	})
	if err != nil {
		return false, mapAwsError(err)
	}

	if len(resp.Prefixes) > 0 || len(resp.Items) > 1 {
		err = syscall.ENOTEMPTY
		isDir = true
		return
	}

	if len(resp.Items) == 1 {
		isDir = true

		if *resp.Items[0].Key != key {
			err = syscall.ENOTEMPTY
		}
	}

	return
}

func (in *Inode) RmDir(name string) (err error) {
	in.logFuse("Rmdir", name)

	isDir, err := in.isEmptyDir(in.fs, name)
	if err != nil {
		return
	}
	// if this was an implicit dir, isEmptyDir would have returned
	// isDir = false
	if isDir {
		cloud, key := in.cloud()
		key = appendChildName(key, name) + "/"

		params := DeleteBlobInput{
			Key: key,
		}

		_, err = cloud.DeleteBlob(&params)
		if err != nil {
			return
		}
	}

	return
}

// Rename can be used to rename files/folders
// semantic of rename:
// rename("any", "not_exists") = ok
// rename("file1", "file2") = ok
// rename("empty_dir1", "empty_dir2") = ok
// rename("nonempty_dir1", "empty_dir2") = ok
// rename("nonempty_dir1", "nonempty_dir2") = ENOTEMPTY
// rename("file", "dir") = EISDIR
// rename("dir", "file") = ENOTDIR
func (in *Inode) renameStorage(from string, newParent *Inode, to string) (err error) {
	in.logFuse("Rename", from, newParent.getChildName(to))

	fromCloud, fromPath := in.cloud()
	toCloud, toPath := newParent.cloud()
	if fromCloud != toCloud {
		// cannot rename across cloud backend
		err = syscall.EINVAL
		return
	}

	fromFullName := appendChildName(fromPath, from)
	fs := in.fs

	var size *uint64
	var fromIsDir bool
	var toIsDir bool
	var renameChildren bool

	fromIsDir, err = in.isEmptyDir(fs, from)
	if err != nil {
		if err == syscall.ENOTEMPTY {
			renameChildren = true
		} else {
			return
		}
	}

	toFullName := appendChildName(toPath, to)

	toIsDir, err = in.isEmptyDir(fs, to)
	if err != nil {
		return
	}

	if fromIsDir && !toIsDir {
		_, err = fromCloud.HeadBlob(&HeadBlobInput{
			Key: toFullName,
		})
		if err == nil {
			return syscall.ENOTDIR
		} else {
			err = mapAwsError(err)
			if err != syscall.ENOENT {
				return
			}
		}
	} else if !fromIsDir && toIsDir {
		return syscall.EISDIR
	}

	if fromIsDir {
		fromFullName += "/"
		toFullName += "/"
		size = PUInt64(0)
	}

	if renameChildren && !fromCloud.Capabilities().DirBlob {
		err = in.renameChildren(fromCloud, fromFullName,
			newParent, toFullName)
		if err != nil {
			return
		}
	} else {
		err = in.renameObject(fs, size, fromFullName, toFullName)
	}
	return
}

func (in *Inode) renameObject(fs *Goofys, size *uint64, fromFullName string, toFullName string) (err error) {
	cloud, _ := in.cloud()

	_, err = cloud.RenameBlob(&RenameBlobInput{
		Source:      fromFullName,
		Destination: toFullName,
	})
	if err == nil || err != syscall.ENOTSUP {
		return
	}

	_, err = cloud.CopyBlob(&CopyBlobInput{
		Source:      fromFullName,
		Destination: toFullName,
		Size:        size,
	})
	if err != nil {
		return
	}

	_, err = cloud.DeleteBlob(&DeleteBlobInput{
		Key: fromFullName,
	})
	if err != nil {
		return
	}
	s3Log.Debugf("Deleted %v", fromFullName)

	return
}

func (in *Inode) LookUpInodeNotDir(name string, c chan HeadBlobOutput, errc chan error) {
	cloud, key := in.cloud()
	key = appendChildName(key, name)
	params := &HeadBlobInput{Key: key}
	resp, err := cloud.HeadBlob(params)
	if err != nil {
		errc <- mapAwsError(err)
		return
	}

	s3Log.Debug(resp)
	c <- *resp
}

func (in *Inode) LookUpInodeDir(name string, c chan ListBlobsOutput, errc chan error) {
	cloud, key := in.cloud()
	key = appendChildName(key, name) + "/"

	resp, err := listBlobsWrapper(cloud, &ListBlobsInput{
		Delimiter: aws.String("/"),
		// Ideally one result should be sufficient. But when azure hierarchical
		// namespaces are enabled, azblob returns "a" when we list blobs under "a/".
		// In such cases we remove "a" from the result. So request for 2 blobs.
		MaxKeys: PUInt32(1),
		Prefix:  &key,
	})

	if err != nil {
		errc <- err
		return
	}

	s3Log.Debug(resp)
	c <- *resp
}

// LookUpInodeMaybeDir returned inode has nil Id
func (in *Inode) LookUpInodeMaybeDir(name string, fullName string) (inode *Inode, err error) {
	errObjectChan := make(chan error, 1)
	objectChan := make(chan HeadBlobOutput, 2)
	errDirBlobChan := make(chan error, 1)
	var errDirChan chan error
	var dirChan chan ListBlobsOutput

	checking := 3
	var checkErr [3]error

	cloud, _ := in.cloud()
	if cloud == nil {
		panic("s3 disabled")
	}

	go in.LookUpInodeNotDir(name, objectChan, errObjectChan)
	if !cloud.Capabilities().DirBlob && !in.fs.flags.Cheap {
		go in.LookUpInodeNotDir(name+"/", objectChan, errDirBlobChan)
		if !in.fs.flags.ExplicitDir {
			errDirChan = make(chan error, 1)
			dirChan = make(chan ListBlobsOutput, 1)
			go in.LookUpInodeDir(name, dirChan, errDirChan)
		}
	}

	for {
		select {
		case resp := <-objectChan:
			err = nil
			inode = NewInode(in.fs, in, &name)
			if !resp.IsDirBlob {
				// XXX/TODO if both object and object/ exists, return dir
				inode.SetFromBlobItem(&resp.BlobItemOutput)
			} else {
				inode.ToDir()
				if resp.LastModified != nil {
					inode.Attributes.Mtime = *resp.LastModified
				}
			}
			inode.fillXattrFromHead(&resp)
			return
		case err = <-errObjectChan:
			checking--
			checkErr[0] = err
			s3Log.Debugf("HEAD %v = %v", fullName, err)
		case resp := <-dirChan:
			err = nil
			if len(resp.Prefixes) != 0 || len(resp.Items) != 0 {
				inode = NewInode(in.fs, in, &name)
				inode.ToDir()
				if len(resp.Items) != 0 && *resp.Items[0].Key == name+"/" {
					// it's actually a dir blob
					entry := resp.Items[0]
					if entry.ETag != nil {
						inode.s3Metadata["etag"] = []byte(*entry.ETag)
					}
					if entry.StorageClass != nil {
						inode.s3Metadata["storage-class"] = []byte(*entry.StorageClass)
					}

				}
				// if cheap is not on, the dir blob
				// could exist but this returned first
				if inode.fs.flags.Cheap {
					inode.ImplicitDir = true
				}
				return
			} else {
				checkErr[2] = syscall.ENOENT
				checking--
			}
		case err = <-errDirChan:
			checking--
			checkErr[2] = err
			s3Log.Debugf("LIST %v/ = %v", fullName, err)
		case err = <-errDirBlobChan:
			checking--
			checkErr[1] = err
			s3Log.Debugf("HEAD %v/ = %v", fullName, err)
		}

		if cloud.Capabilities().DirBlob {
			return
		}

		switch checking {
		case 2:
			if in.fs.flags.Cheap {
				go in.LookUpInodeNotDir(name+"/", objectChan, errDirBlobChan)
			}
		case 1:
			if in.fs.flags.ExplicitDir {
				checkErr[2] = syscall.ENOENT
				goto doneCase
			} else if in.fs.flags.Cheap {
				errDirChan = make(chan error, 1)
				dirChan = make(chan ListBlobsOutput, 1)
				go in.LookUpInodeDir(name, dirChan, errDirChan)
			}
			break
		doneCase:
			fallthrough
		case 0:
			for _, e := range checkErr {
				if e != syscall.ENOENT {
					err = e
					return
				}
			}

			err = syscall.ENOENT
			return
		}
	}
}
