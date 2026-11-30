;;; matrix-export.el --- Search a local Matrix archive -*- lexical-binding: t; -*-

(require 'browse-url)
(require 'cl-lib)
(require 'hl-line)
(require 'json)
(require 'seq)
(require 'subr-x)
(require 'tabulated-list)
(require 'url-util)

(defgroup matrix-export nil
  "Browse a local Matrix archive."
  :group 'applications)

(defcustom matrix-export-program "matrix-export"
  "Path or executable name of the matrix-export CLI."
  :type 'file)

(defcustom matrix-export-config-file nil
  "Optional path to the Matrix export TOML configuration."
  :type '(choice (const :tag "Use CLI default" nil) file))

(defcustom matrix-export-output-directory nil
  "Optional archive directory that overrides the CLI configuration."
  :type '(choice (const :tag "Use CLI configuration" nil) directory))

(defcustom matrix-export-download-directory nil
  "Directory for attachments opened with `matrix-export-view-attachment'.
Nil uses the system Downloads directory with a matrix-export subdirectory."
  :type '(choice (const :tag "Use system Downloads" nil) directory))

(defcustom matrix-export-homeserver nil
  "Optional homeserver override used for sync and attachment downloads."
  :type '(choice (const :tag "Use saved session" nil) string))

(defcustom matrix-export-element-url "https://app.element.io"
  "Base URL of the Element Web instance used to open messages."
  :type 'string)

(defcustom matrix-export-read-state-file
  (expand-file-name "matrix-export-read.jsonl" user-emacs-directory)
  "File that records messages previewed locally in Emacs."
  :type 'file)

(defcustom matrix-export-fold-state-file
  (expand-file-name "matrix-export-folds.jsonl" user-emacs-directory)
  "File that records which threads are folded in Emacs."
  :type 'file)

(defface matrix-export-unread '((t :weight bold))
  "Face for unread messages and folded threads with unread messages.")

(defvar matrix-export-search-history nil)
(defvar matrix-export-viewer-history nil)
(defvar matrix-export--read-states nil)
(defvar matrix-export--fold-state nil)
(defvar-local matrix-export--read-state-location nil)
(defvar-local matrix-export--preview nil)
(defvar-local matrix-export--preview-window nil)
(defvar-local matrix-export--preview-id nil)
(defvar-local matrix-export--process nil)
(defvar-local matrix-export--sync-process nil)
(defvar-local matrix-export--sync-log nil)
(defvar-local matrix-export--sync-log-owner nil)
(defvar-local matrix-export--query "")
(defvar-local matrix-export--threaded nil)
(defvar-local matrix-export--folded-threads nil)
(defvar-local matrix-export--unread-replies nil)
(defvar-local matrix-export--unread-reply-threads nil)
(defvar-local matrix-export--context-bounds nil)
(defvar-local matrix-export--context-entries nil)
(defvar-local matrix-export--pending-selection nil)
(defvar-local matrix-export--command nil)
(defvar-local matrix-export--status "")

(defun matrix-export--cli ()
  (let* ((candidate (expand-file-name matrix-export-program))
         (program (or (and (file-executable-p candidate)
                           (not (file-directory-p candidate))
                           candidate)
                      (executable-find matrix-export-program))))
    (unless program
      (user-error "Cannot find matrix-export. Set matrix-export-program"))
    (append (list program)
            (when matrix-export-config-file
              (list "--config" (expand-file-name matrix-export-config-file)))
            (when matrix-export-output-directory
              (list "--output" (expand-file-name matrix-export-output-directory))))))

(defun matrix-export--cancel ()
  (when (processp matrix-export--process)
    (let ((process matrix-export--process))
      (setq matrix-export--process nil)
      (when (process-live-p process)
        (delete-process process)))))

(defun matrix-export--request (arguments callback &optional on-batch on-error)
  (matrix-export--cancel)
  (let* ((target (current-buffer))
         (output (generate-new-buffer " *matrix-export output*"))
         (errors (generate-new-buffer " *matrix-export errors*"))
         (command (append matrix-export--command arguments))
         (remainder "")
         stream-error)
    (condition-case problem
        (setq matrix-export--process
              (make-process
               :name "matrix-export"
               :command command
               :buffer output
               :stderr errors
               :coding 'utf-8-unix
               :connection-type 'pipe
               :noquery t
               :filter
               (when on-batch
                 (lambda (process chunk)
                   (when (and (buffer-live-p target) (not stream-error))
                     (with-current-buffer target
                       (when (eq matrix-export--process process)
                         (condition-case problem
                             (save-match-data
                               (let ((text (concat remainder chunk))
                                     (start 0))
                                 (while (string-match "\n" text start)
                                   (let ((end (match-end 0)))
                                     (funcall on-batch
                                              (json-parse-string (substring text start (1- end))
                                                                 :object-type 'alist :array-type 'list
                                                                 :null-object nil))
                                     (setq start end)))
                                 (setq remainder (substring text start))))
                           (error (setq stream-error problem))))))))
               :sentinel
               (lambda (process _event)
                 (when (memq (process-status process) '(exit signal failed))
                   (unwind-protect
                       (when (buffer-live-p target)
                         (with-current-buffer target
                           (when (eq matrix-export--process process)
                             (setq matrix-export--process nil)
                             (condition-case problem
                                 (cond
                                  (stream-error (signal (car stream-error) (cdr stream-error)))
                                  ((not (zerop (process-exit-status process)))
                                   (let ((reason (with-current-buffer errors
                                                   (string-trim (buffer-string)))))
                                     (error "%s" (if (string-empty-p reason)
                                                      "matrix-export request failed"
                                                    reason))))
                                  (on-batch
                                   (unless (string-empty-p remainder)
                                     (error "Incomplete Matrix search results"))
                                   (funcall callback nil))
                                  (t
                                   (funcall callback
                                            (with-current-buffer output
                                              (goto-char (point-min))
                                              (json-parse-buffer :object-type 'alist
                                                                 :array-type 'list
                                                                 :null-object nil)))))
                               (error
                                (when on-error (funcall on-error))
                                (setq matrix-export--status " Request failed")
                                (message "%s" (error-message-string problem))))
                             (force-mode-line-update))))
                     (when (buffer-live-p output) (kill-buffer output))
                     (when (buffer-live-p errors) (kill-buffer errors)))))))
      (error
       (kill-buffer output)
       (kill-buffer errors)
       (when on-error
         (funcall on-error)
         (setq matrix-export--status " Request failed")
         (force-mode-line-update))
       (signal (car problem) (cdr problem))))))

(defun matrix-export--date (milliseconds)
  (if milliseconds
      (format-time-string "%Y-%m-%d %H:%M" (seconds-to-time (/ milliseconds 1000.0)))
    ""))

(defun matrix-export--load-local-state (path cached kind)
  (let ((file (expand-file-name path user-emacs-directory)))
    (if (equal file (car cached))
        cached
      (let ((state (make-hash-table :test 'equal)))
        (condition-case problem
            (when (file-exists-p file)
              (with-temp-buffer
                (let ((coding-system-for-read 'utf-8-unix))
                  (insert-file-contents file))
                (while (not (eobp))
                  (let ((record (ignore-errors
                                  (json-parse-string
                                   (buffer-substring-no-properties (point) (line-end-position))
                                   :array-type 'list :false-object :false))))
                    (when (and (consp record) (stringp (car record)) (stringp (cadr record)))
                      (let ((id (cons (car record) (cadr record))))
                        (if (eq (nth 2 record) :false)
                            (remhash id state)
                          (puthash id t state)))))
                  (forward-line 1))))
          (file-error (message "Matrix %s state could not be loaded (%s)"
                               kind (error-message-string problem))))
        (cons file state)))))

(defun matrix-export--append-local-state (file records kind)
  (let ((coding-system-for-write 'utf-8-unix))
    (condition-case problem
        (progn
          (make-directory (file-name-directory file) t)
          (let* ((size (file-attribute-size (file-attributes (file-truename file))))
                 (needs-newline
                  (and size (> size 0)
                       (with-temp-buffer
                         (insert-file-contents-literally file nil (1- size) size)
                         (not (eq (char-before (point-max)) ?\n))))))
            (with-file-modes #o600
              (write-region (concat (when needs-newline "\n")
                                    (mapconcat (lambda (record) (concat (json-serialize record) "\n"))
                                               records ""))
                            nil file 'append 'silent)))
          t)
      (file-error (message "Matrix %s state could not be saved (%s)"
                           kind (error-message-string problem))
                  nil))))

(defun matrix-export--read-state-path (&optional resolve)
  (let ((file (expand-file-name matrix-export-read-state-file user-emacs-directory)))
    (when (or resolve (not (equal file (car matrix-export--read-state-location))))
      (setq matrix-export--read-state-location
            (cons file (condition-case nil (file-truename file) (file-error file)))))
    (cdr matrix-export--read-state-location)))

(defun matrix-export--for-read-state-buffers (file update)
  (dolist (buffer (buffer-list))
    (with-current-buffer buffer
      (when (and (derived-mode-p 'matrix-export-search-mode)
                 matrix-export--unread-replies
                 (equal file (matrix-export--read-state-path)))
        (save-restriction
          (widen)
          (funcall update))))))

(defun matrix-export--load-read-state (&optional reload)
  (let* ((file (matrix-export--read-state-path reload))
         (cache (or matrix-export--read-states
                    (setq matrix-export--read-states (make-hash-table :test 'equal))))
         (previous (gethash file cache))
         (messages (or (unless reload previous)
                       (puthash file (cdr (matrix-export--load-local-state file nil "read")) cache))))
    (when (and previous (not (eq previous messages))
               (or (/= (hash-table-count previous) (hash-table-count messages))
                   (cl-loop for id being the hash-keys of previous
                            thereis (not (gethash id messages)))))
      (matrix-export--for-read-state-buffers
       file (lambda ()
              (matrix-export--reset-unread-replies)
              (matrix-export--index-unread-replies tabulated-list-entries)
              (matrix-export--refresh-unread-rows nil))))
    messages))

(defun matrix-export--saved-folds ()
  (setq matrix-export--fold-state
        (matrix-export--load-local-state matrix-export-fold-state-file
                                         matrix-export--fold-state "fold"))
  (cdr matrix-export--fold-state))

(defun matrix-export--save-fold (id folded)
  (let ((folds (matrix-export--saved-folds)))
    (when (matrix-export--append-local-state
           (car matrix-export--fold-state) (list (vector (car id) (cdr id) (or folded :false))) "fold")
      (if folded (puthash id t folds) (remhash id folds))
      t)))

(defun matrix-export--clear-unread-face (start end)
  (let ((inhibit-read-only t))
    (while (< start end)
      (let ((face (get-text-property start 'face))
            (next (next-single-property-change start 'face nil end)))
        (cond
         ((eq face 'matrix-export-unread)
          (remove-text-properties start next '(face nil)))
         ((eq (car-safe face) 'matrix-export-unread)
          (put-text-property start next 'face (cdr face))))
        (setq start next)))))

(defun matrix-export--refresh-unread-row (start end)
  (let ((face (get-text-property start 'face)))
    (if (matrix-export--row-unread-p (tabulated-list-get-id start)
                                    (tabulated-list-get-entry start))
        (unless (or (eq face 'matrix-export-unread)
                    (eq (car-safe face) 'matrix-export-unread))
          (let ((inhibit-read-only t))
            (add-face-text-property start end 'matrix-export-unread)))
      (matrix-export--clear-unread-face start end))))

(defun matrix-export--refresh-unread-rows (ids &optional roots)
  (save-excursion
    (if (and ids (null matrix-export--context-entries)
             (null roots) (= (hash-table-count ids) 1) (gethash (tabulated-list-get-id) ids))
        (matrix-export--refresh-unread-row (line-beginning-position) (line-beginning-position 2))
      (goto-char (point-min))
      (let ((matches (lambda (_ id)
                       (and id (or (null ids) (gethash id ids) (and roots (gethash id roots))))))
            match)
        (while (setq match (text-property-search-forward 'tabulated-list-id nil matches))
          (matrix-export--refresh-unread-row (prop-match-beginning match) (prop-match-end match)))))
    (set-buffer-modified-p nil)))

(defun matrix-export--apply-read-rows (ids)
  (let (roots)
    (maphash
     (lambda (id _)
       (when-let* ((root (gethash id matrix-export--unread-reply-threads)))
         (remhash id matrix-export--unread-reply-threads)
         (let ((remaining (1- (gethash root matrix-export--unread-replies))))
           (if (> remaining 0)
               (puthash root remaining matrix-export--unread-replies)
             (remhash root matrix-export--unread-replies)
             (when (gethash root matrix-export--folded-threads)
               (unless roots (setq roots (make-hash-table :test 'equal)))
               (puthash root t roots))))))
     ids)
    (matrix-export--refresh-unread-rows ids roots)))

(defun matrix-export--mark-read (ids)
  (let* ((file (matrix-export--read-state-path t))
         (messages (matrix-export--load-read-state))
         (changed (make-hash-table :test 'equal))
         records)
    (dolist (id ids)
      (unless (or (gethash id messages) (gethash id changed))
        (puthash id t changed)
        (push (vector (car id) (cdr id)) records)))
    (when (and records (matrix-export--append-local-state file (nreverse records) "read"))
      (maphash (lambda (id _) (puthash id t messages)) changed)
      (matrix-export--for-read-state-buffers
       file (lambda () (matrix-export--apply-read-rows changed))))))

(defun matrix-export--message-row-id ()
  (when-let* ((entry (tabulated-list-get-entry)))
    (unless (string-empty-p (aref entry 1))
      (tabulated-list-get-id))))

(defun matrix-export-mark-read ()
  "Mark the current message, folded thread, or selected messages as read locally."
  (interactive)
  (if (use-region-p)
      (let ((start (region-beginning))
            (end (region-end))
            ids)
        (if (and (= start (point-min)) (= end (point-max)))
            (dolist (entries (list tabulated-list-entries matrix-export--context-entries))
              (dolist (entry entries)
                (unless (string-empty-p (aref (cadr entry) 1))
                  (push (car entry) ids))))
          (save-excursion
            (goto-char start)
            (while (< (point) end)
              (when-let* ((id (matrix-export--message-row-id)))
                (push id ids))
              (forward-line 1))))
        (matrix-export--mark-read (nreverse ids))
        (deactivate-mark))
    (when-let* ((id (tabulated-list-get-id))
                (entry (tabulated-list-get-entry)))
      (let ((ids (when (matrix-export--message-row-id) (list id))))
        (when (and (equal id (matrix-export--thread-key entry))
                   (not (matrix-export--context-group entry))
                   (gethash id matrix-export--folded-threads)
                   (gethash id matrix-export--unread-replies))
          (maphash (lambda (reply thread)
                     (when (equal thread id)
                       (push reply ids)))
                   matrix-export--unread-reply-threads))
        (when ids
          (matrix-export--mark-read (nreverse ids)))))))

(defun matrix-export--tabulated-row (row)
  (let* ((room (alist-get 'room_id row))
         (thread (alist-get 'thread_info row))
         (label (concat (when (eq (alist-get 'reply row) t) "  -> ")
                        (when thread (format "[%d/%d] " (alist-get 'position thread)
                                             (alist-get 'total thread)))
                        (alist-get 'thread row))))
    (when thread
      (put-text-property 0 (length label) 'matrix-export-thread
                         (cons room (alist-get 'root thread)) label))
    (list (cons room (alist-get 'event_id row))
          (vector (propertize (matrix-export--date (alist-get 'when row)) 'face 'shadow)
                  (propertize (or (alist-get 'display_name row) (alist-get 'from row))
                              'face 'font-lock-variable-name-face)
                  (propertize (alist-get 'room row) 'face 'font-lock-type-face)
                  label))))

(defun matrix-export--thread-key (entry)
  (when entry
    (get-text-property 0 'matrix-export-thread (aref entry 3))))

(defun matrix-export--message-unread-p (id entry)
  (and (not (string-empty-p (aref entry 1)))
       (not (gethash id (matrix-export--load-read-state)))))

(defun matrix-export--context-group (entry)
  (when entry
    (get-text-property 0 'matrix-export-context (aref entry 3))))

(defun matrix-export--row-unread-p (id entry)
  (or (matrix-export--message-unread-p id entry)
      (and (not (matrix-export--context-group entry))
           (gethash id matrix-export--folded-threads)
           (gethash id matrix-export--unread-replies))))

(defun matrix-export--reset-unread-replies ()
  (setq matrix-export--unread-replies (make-hash-table :test 'equal)
        matrix-export--unread-reply-threads (make-hash-table :test 'equal)))

(defun matrix-export--index-unread-replies (entries)
  (let* ((root (matrix-export--thread-key (cadar entries)))
         (continued (and root (not (equal root (caar entries)))
                         (gethash root matrix-export--folded-threads)
                         (not (gethash root matrix-export--unread-replies)))))
    (dolist (row entries)
      (let* ((id (car row))
             (entry (cadr row))
             (thread (matrix-export--thread-key entry)))
        (when (and thread (not (equal id thread))
                   (matrix-export--message-unread-p id entry))
          (puthash id thread matrix-export--unread-reply-threads)
          (puthash thread (1+ (gethash thread matrix-export--unread-replies 0))
                   matrix-export--unread-replies))))
    (when (and continued (gethash root matrix-export--unread-replies))
      root)))

(defun matrix-export--print-row (id entry)
  (let ((thread (matrix-export--thread-key entry)))
    (unless (and thread (not (equal thread id))
                 (gethash thread matrix-export--folded-threads))
      (let ((start (point))
            (inhibit-read-only t))
        (tabulated-list-print-entry id entry)
        (when (matrix-export--row-unread-p id entry)
          (add-face-text-property start (point) 'matrix-export-unread))))))

(defun matrix-export-toggle-thread ()
  "Fold or unfold the thread at point."
  (interactive)
  (when-let* ((thread (and matrix-export--threaded
                          (matrix-export--thread-key (tabulated-list-get-entry)))))
    (let ((folded (not (gethash thread matrix-export--folded-threads)))
          (inhibit-read-only t))
      (when (matrix-export--save-fold thread folded)
        (beginning-of-line)
        (while (and (not (bobp)) (not (equal thread (tabulated-list-get-id))))
          (forward-line -1))
        (let ((root (list thread (tabulated-list-get-entry))))
          (save-excursion
            (forward-line 1)
            (if (not folded)
                (let ((replies (cdr (member root tabulated-list-entries))))
                  (remhash thread matrix-export--folded-threads)
                  (while (equal thread (matrix-export--thread-key (cadar replies)))
                    (apply #'matrix-export--print-row (pop replies))))
              (puthash thread t matrix-export--folded-threads)
              (let ((start (point)))
                (while (equal thread (matrix-export--thread-key (tabulated-list-get-entry)))
                  (forward-line 1))
                (delete-region start (point))))))
        (matrix-export--refresh-unread-row (point) (line-beginning-position 2))
        (set-buffer-modified-p nil)
        (matrix-export--refresh-selection)))))

(defun matrix-export--refresh-selection (&optional reload-preview)
  (hl-line-highlight)
  (matrix-export--follow-selection reload-preview))

(defun matrix-export--row-group (&optional position)
  (let ((entry (tabulated-list-get-entry position)))
    (when entry
      (or (matrix-export--context-group entry)
          (matrix-export--thread-key entry)
          (tabulated-list-get-id position)))))

(defun matrix-export--insert-context-row (row group seen)
  (when row
    (let* ((record (matrix-export--tabulated-row row))
           (id (car record))
           (entry (cadr record)))
      (unless (gethash id seen)
        (aset entry 3 (propertize (concat "  [Context] " (aref entry 3))
                                 'matrix-export-context group))
        (matrix-export--print-row id entry)
        (push record matrix-export--context-entries)
        (puthash id t seen)
        t))))

(defun matrix-export--insert-room-context (group older newer)
  (let ((selection (copy-marker (point) t))
        (seen (make-hash-table :test 'equal))
        (inhibit-read-only t)
        start added)
    (when (gethash group matrix-export--folded-threads)
      (let ((replies (cdr (seq-drop-while (lambda (row) (not (equal group (car row))))
                                           tabulated-list-entries))))
        (while (equal group (matrix-export--thread-key (cadar replies)))
          (puthash (caar replies) t seen)
          (setq replies (cdr replies)))))
    (unwind-protect
        (progn
          (beginning-of-line)
          (while (and (not (bobp))
                      (equal group (matrix-export--row-group (line-beginning-position 0))))
            (forward-line -1))
          (setq start (point))
          (while (and (not (eobp)) (equal group (matrix-export--row-group)))
            (puthash (tabulated-list-get-id) t seen)
            (forward-line 1))
          (setq added (matrix-export--insert-context-row older group seen))
          (goto-char start)
          (setq added (or (matrix-export--insert-context-row newer group seen) added))
          (set-buffer-modified-p nil))
      (goto-char selection)
      (set-marker selection nil))
    (matrix-export--refresh-selection)
    added))

(defun matrix-export-expand-room-context ()
  "Add the next older and newer messages from the selected message's room."
  (interactive)
  (let ((id (matrix-export--message-row-id))
        (group (matrix-export--row-group)))
    (unless id
      (user-error "Select an archived message to expand its room context"))
    (let* ((bounds (alist-get group matrix-export--context-bounds nil nil #'equal))
           (older-from (or (car bounds) (cdr id)))
           (newer-from (or (cdr bounds) (cdr id)))
           (entries tabulated-list-entries)
           (command matrix-export--command)
           (context
            (with-temp-buffer
              (let ((status (apply #'process-file (car command) nil '(t t) nil
                                   (append (cdr command)
                                           (list "context" (concat "--room=" (car id))
                                                 (concat "--event=" (cdr id))
                                                 (concat "--older-from=" older-from)
                                                 (concat "--newer-from=" newer-from))))))
                (unless (eq status 0)
                  (user-error "%s" (string-trim (buffer-string))))
                (goto-char (point-min))
                (json-parse-buffer :object-type 'alist :null-object nil)))))
      (when (and (eq entries tabulated-list-entries) (equal group (matrix-export--row-group)))
        (let ((older (alist-get 'older context))
              (newer (alist-get 'newer context)))
          (setf (alist-get group matrix-export--context-bounds nil nil #'equal)
                (cons (or (alist-get 'event_id older) older-from)
                      (or (alist-get 'event_id newer) newer-from)))
          (unless (matrix-export--insert-room-context group older newer)
            (message (if (or older newer) "Adjacent room messages are already in this group"
                       "No more messages in this room"))))))))

(defun matrix-export--remove-replaced-context (entries)
  (when matrix-export--context-entries
    (let ((replacements (make-hash-table :test 'equal)))
      (setq matrix-export--context-entries
            (seq-remove (lambda (row)
                          (when-let* ((id (car row))
                                      (group (matrix-export--context-group (cadr row)))
                                      (replacement (assoc id entries))
                                      ((equal group (or (matrix-export--thread-key (cadr replacement))
                                                        id))))
                            (puthash (cons id group) replacement replacements)))
                        matrix-export--context-entries))
      (unless (zerop (hash-table-count replacements))
        (cl-labels ((replacement-at-point ()
                     (gethash (cons (tabulated-list-get-id)
                                    (matrix-export--context-group (tabulated-list-get-entry)))
                              replacements)))
          (let ((selected (replacement-at-point))
                (inhibit-read-only t))
            (save-excursion
              (goto-char (point-min))
              (while (not (eobp))
                (if (replacement-at-point)
                    (delete-region (point) (line-beginning-position 2))
                  (forward-line 1))))
            selected))))))

(defun matrix-export--append-search-rows (entries)
  (let ((selected (matrix-export--remove-replaced-context entries)))
    (save-excursion
      (goto-char (point-max))
      (when-let* ((thread (matrix-export--thread-key (cadar entries))))
        (while (and (not (bobp))
                    (equal thread (matrix-export--context-group
                                   (tabulated-list-get-entry (line-beginning-position 0)))))
          (forward-line -1))
        (while (equal thread (matrix-export--thread-key (cadar entries)))
          (apply tabulated-list-printer (pop entries))))
      (goto-char (point-max))
      (dolist (entry entries)
        (apply tabulated-list-printer entry)))
    (when selected
      (let* ((thread (matrix-export--thread-key (cadr selected)))
             (id (if (and thread (gethash thread matrix-export--folded-threads))
                     thread
                   (car selected)))
             (match (save-excursion
                      (goto-char (point-min))
                      (while (and (not (eobp))
                                  (or (not (equal id (tabulated-list-get-id)))
                                      (matrix-export--context-group (tabulated-list-get-entry))))
                        (forward-line 1))
                      (unless (eobp) (point)))))
        (when match
          (goto-char match))))
    (set-buffer-modified-p nil)))

(defun matrix-export--result-status (count loading)
  (setq matrix-export--status
        (format " %s%d %s%s" (if matrix-export--threaded "Threaded · " "")
                count (if (= count 1) "result" "results")
                (if loading " · Loading…" "")))
  (force-mode-line-update))

(defun matrix-export--clear-results ()
  (matrix-export--reset-unread-replies)
  (setq tabulated-list-entries nil
        matrix-export--context-bounds nil
        matrix-export--context-entries nil
        matrix-export--pending-selection nil)
  (tabulated-list-print)
  (matrix-export--refresh-selection))

(defun matrix-export--pending-selection-id ()
  (when (and matrix-export--pending-selection
             (= (cdr matrix-export--pending-selection) (point)))
    (car matrix-export--pending-selection)))

(defun matrix-export-refresh ()
  "Reload the current Matrix search and saved read and fold state."
  (interactive)
  (setq matrix-export--fold-state nil)
  (matrix-export--load-read-state t)
  (setq matrix-export--status " Searching…")
  (force-mode-line-update)
  (setq matrix-export--pending-selection
        (when-let* ((id (or (matrix-export--pending-selection-id) (tabulated-list-get-id))))
          (cons id (point))))
  (let ((first t)
        (count 0)
        tail)
    (matrix-export--request
     (append (list "search" "--stream" (concat "--query=" matrix-export--query))
             (when matrix-export--threaded (list "--threads")))
     (lambda (_)
       (cond (first (matrix-export--clear-results))
             (matrix-export--pending-selection
              (setq matrix-export--pending-selection nil)
              (matrix-export--refresh-selection)))
       (matrix-export--result-status count nil))
     (lambda (rows)
       (when first
         (setq matrix-export--folded-threads (copy-hash-table (matrix-export--saved-folds)))
         (matrix-export--reset-unread-replies))
       (let* ((entries (mapcar #'matrix-export--tabulated-row rows))
              (first-batch first)
              (selected (matrix-export--pending-selection-id))
              (continued (matrix-export--index-unread-replies entries)))
         (if first
             (progn
               (setq first nil
                     matrix-export--context-bounds nil
                     matrix-export--context-entries nil
                     tabulated-list-entries entries)
               (tabulated-list-print t))
           (matrix-export--append-search-rows entries)
           (setcdr tail entries))
         (when continued
           (let ((ids (make-hash-table :test 'equal)))
             (puthash continued t ids)
             (matrix-export--refresh-unread-rows ids)))
         (setq tail (last entries)
               count (+ count (length entries)))
         (let ((restored
                (when selected
                  (or (equal selected (tabulated-list-get-id))
                      (when-let* ((entry (assoc selected entries))
                                  (position (text-property-any (point-min) (point-max)
                                                               'tabulated-list-id (car entry))))
                        (goto-char position))))))
           (setq matrix-export--pending-selection
                 (when (and selected (not restored)) (cons selected (point))))
           (matrix-export--refresh-selection (or first-batch restored)))
         (matrix-export--result-status count t)
         (when (and first-batch (get-buffer-window (current-buffer)))
           (redisplay))))
     #'matrix-export--clear-results)))

(defun matrix-export-toggle-threads ()
  "Toggle grouping by thread and sorting by latest activity."
  (interactive)
  (setq matrix-export--threaded (not matrix-export--threaded))
  (matrix-export-refresh))

(defun matrix-export--search-query (query)
  (unless (equal query matrix-export--query)
    (matrix-export--cancel)
    (setq matrix-export--query query)
    (matrix-export--clear-results)
    (deactivate-mark))
  (matrix-export-refresh))

(defconst matrix-export--search-filters '("from:" "room:" "attachment:" "date:"))
(defconst matrix-export--search-operators '("AND" "OR" "NOT" "XOR" "NEAR" "ADJ"))

(defun matrix-export--complete-search-keyword ()
  (let* ((prompt-end (minibuffer-prompt-end))
         (end (point))
         (start (save-excursion (skip-chars-backward "A-Za-z" prompt-end) (point))))
    (when (and (or (= start prompt-end)
                   (save-excursion
                     (goto-char (1- start))
                     (looking-at-p "[[:space:]()]")))
               (not (looking-at-p "[^[:space:]()]")))
      (let ((depth 0)
            (case-fold-search t)
            in-quote)
        (save-excursion
          (goto-char prompt-end)
          (while (and (not in-quote)
                      (re-search-forward
                       (concat "\\_<" (regexp-opt matrix-export--search-filters t)
                               "\"\\|[\"“”()]")
                       start t))
            (pcase (char-before)
              (?\( (cl-incf depth))
              (?\) (cl-decf depth))
              (_ (setq in-quote
                       (not (re-search-forward
                             (if (match-beginning 1) "\\=\\(?:[^\"\\\\]\\|\\\\.\\)*\"" "[\"“”]")
                             start t)))))))
        (unless in-quote
          (list start end
                (if (zerop depth)
                    (append matrix-export--search-filters matrix-export--search-operators)
                  matrix-export--search-operators)
                :exclusive 'no))))))

(defun matrix-export--setup-search-minibuffer ()
  (let ((map (make-sparse-keymap)))
    (define-key map (kbd "TAB") #'completion-at-point)
    (define-key map (kbd "<tab>") #'completion-at-point)
    (use-local-map (make-composed-keymap map (current-local-map))))
  (setq-local completion-ignore-case t)
  (add-hook 'completion-at-point-functions #'matrix-export--complete-search-keyword nil t))

(defun matrix-export-search ()
  "Search text with optional from:, date:, room:, and attachment: filters.
Press TAB in the prompt to complete a query keyword.
An empty query shows all messages."
  (interactive)
  (matrix-export--search-query
   (string-trim
    (minibuffer-with-setup-hook #'matrix-export--setup-search-minibuffer
      (read-string "Matrix search: " nil 'matrix-export-search-history)))))

(defun matrix-export-show-room ()
  "Show all archived messages from the selected message's room."
  (interactive)
  (let ((id (matrix-export--message-row-id)))
    (unless id (user-error "Select an archived message to show its room"))
    (setq matrix-export--threaded t)
    (matrix-export--search-query (concat "room:" (json-serialize (car id))))))

(defun matrix-export--quit-search ()
  "Close the preview or return to all messages from a filtered search."
  (interactive)
  (cond
   ((and (buffer-live-p matrix-export--preview)
         (with-current-buffer matrix-export--preview
           (matrix-export--message-pane)))
    (matrix-export--kill-preview))
   ((not (string-empty-p matrix-export--query))
    (matrix-export--search-query ""))))

(defun matrix-export--quit ()
  (interactive)
  (when (kill-buffer (current-buffer))
    (set-buffer (window-buffer (selected-window)))))

(defun matrix-export--message-pane ()
  (when (and (window-live-p matrix-export--preview-window)
             (eq (window-buffer matrix-export--preview-window) (current-buffer)))
    matrix-export--preview-window))

(defun matrix-export--delete-message-pane ()
  (when-let* ((pane (matrix-export--message-pane)))
    (when (eq (window-deletable-p pane) t)
      (delete-window pane))))

(defun matrix-export--kill-preview ()
  (when (buffer-live-p matrix-export--preview)
    (kill-buffer matrix-export--preview)))

(defun matrix-export--message-sender (detail)
  (when-let* ((sender (alist-get 'from detail)))
    (if-let* ((name (alist-get 'display_name detail)))
        (format "%s (%s)" name sender)
      sender)))

(defun matrix-export--insert-message-link (label url)
  (insert-text-button label 'follow-link t
                      'action (lambda (_) (browse-url url))))

(defun matrix-export--show-message (detail)
  (let ((inhibit-read-only t)
        (url (alist-get 'url detail)))
    (erase-buffer)
    (insert (propertize "Room: " 'face 'bold) (alist-get 'room detail) "\n")
    (when-let* ((sender (matrix-export--message-sender detail)))
      (insert (propertize "From: " 'face 'bold) sender "\n"))
    (when-let* ((date (alist-get 'when detail)))
      (insert (propertize "When: " 'face 'bold) (matrix-export--date date) "\n"))
    (insert (propertize "URL:  " 'face 'bold))
    (matrix-export--insert-message-link url url)
    (insert "\n\n")
    (when-let* ((original (alist-get 'in_reply_to detail)))
      (insert (propertize "In reply to: " 'face 'bold))
      (matrix-export--insert-message-link
       (or (matrix-export--message-sender original) "Referenced message")
       (alist-get 'url original))
      (insert "\n" (replace-regexp-in-string "^" "│ " (alist-get 'body original)) "\n\n"))
    (insert (alist-get 'body detail))
    (goto-char (point-min))
    (when-let* ((pane (matrix-export--message-pane)))
      (set-window-point pane (point-min))
      (set-window-start pane (point-min))
      (when (and (numberp (alist-get 'when detail))
                 (buffer-live-p matrix-export--sync-log-owner))
        (let ((id matrix-export--preview-id))
          (with-current-buffer matrix-export--sync-log-owner
            (matrix-export--mark-read (list id))))))
    (setq matrix-export--status "")))

(defun matrix-export--load-preview (id)
  (setq matrix-export--preview-id id
        matrix-export--status (if id " Loading…" ""))
  (let ((inhibit-read-only t))
    (erase-buffer))
  (if id
      (matrix-export--request
       (list "message" (concat "--room=" (car id)) (concat "--event=" (cdr id)))
       #'matrix-export--show-message)
    (matrix-export--cancel))
  (force-mode-line-update))

(defun matrix-export--follow-selection (&optional reload-preview)
  (unless (matrix-export--pending-selection-id)
    (setq matrix-export--pending-selection nil)
    (when (buffer-live-p matrix-export--preview)
      (let ((id (tabulated-list-get-id)))
        (with-current-buffer matrix-export--preview
          (when (and (matrix-export--message-pane)
                     (or (and reload-preview id)
                         (not (equal id matrix-export--preview-id))))
            (matrix-export--load-preview id)))))))

(defun matrix-export--row-range ()
  (when (tabulated-list-get-id)
    (cons (line-beginning-position) (line-beginning-position 2))))

(defun matrix-export--track-selection ()
  (matrix-export--load-read-state)
  (setq-local hl-line-sticky-flag t
              tabulated-list-printer #'matrix-export--print-row
              hl-line-range-function #'matrix-export--row-range
              mode-line-process '(:eval (concat matrix-export--status
                                                (when matrix-export--sync-process " · Syncing…"))))
  (unless matrix-export--folded-threads
    (setq matrix-export--folded-threads (copy-hash-table (matrix-export--saved-folds))))
  (unless matrix-export--unread-replies
    (matrix-export--reset-unread-replies)
    (matrix-export--index-unread-replies tabulated-list-entries))
  (hl-line-mode 1)
  (when (buffer-live-p matrix-export--preview)
    (let ((owner (current-buffer)))
      (with-current-buffer matrix-export--preview
        (setq matrix-export--sync-log-owner owner))))
  (add-hook 'post-command-hook #'matrix-export--follow-selection nil t))

(defun matrix-export-open-message ()
  "Preview the selected message or thread root below the list."
  (interactive)
  (let* ((id (tabulated-list-get-id))
         (owner (current-buffer))
         (directory default-directory)
         (command matrix-export--command)
         (pane (when (buffer-live-p matrix-export--preview)
                 (with-current-buffer matrix-export--preview
                   (matrix-export--message-pane)))))
    (unless id (user-error "No message on this line"))
    (unless (equal id (matrix-export--pending-selection-id))
      (setq matrix-export--pending-selection nil))
    (unless (and pane (eq (window-frame pane) (selected-frame)))
      (let ((new-pane (split-window (selected-window) nil 'below)))
        (when pane
          (with-current-buffer matrix-export--preview
            (matrix-export--delete-message-pane)))
        (setq pane new-pane)))
    (unless (buffer-live-p matrix-export--preview)
      (setq matrix-export--preview (generate-new-buffer "*Matrix message*"))
      (with-current-buffer matrix-export--preview
        (matrix-export-message-mode)))
    (set-window-buffer pane matrix-export--preview)
    (with-current-buffer matrix-export--preview
      (setq default-directory directory
            matrix-export--preview-window pane
            matrix-export--sync-log-owner owner
            matrix-export--command command)
      (matrix-export--load-preview id))))

(defun matrix-export--selected-message ()
  (if (derived-mode-p 'matrix-export-message-mode)
      matrix-export--preview-id
    (tabulated-list-get-id)))

(defun matrix-export-open-in-element ()
  "Open the selected or previewed message in Element Web."
  (interactive)
  (let ((id (matrix-export--selected-message)))
    (unless (consp id)
      (user-error "No message selected"))
    (browse-url
     (concat (string-trim-right matrix-export-element-url "/+")
             "/#/room/" (url-hexify-string (car id))
             "/" (url-hexify-string (cdr id))))))

(defun matrix-export-view-attachment ()
  "Download the selected or previewed message's attachment and open it."
  (interactive)
  (let ((id (matrix-export--selected-message)))
    (unless (consp id)
      (user-error "No message selected"))
    (let* ((default (or (executable-find "xdg-open")
                        (and (eq system-type 'darwin) (executable-find "open"))
                        (executable-find "emacs")))
           (prompt (if default
                       (format "Open attachment with (default %s): " (file-name-nondirectory default))
                     "Open attachment with: "))
           (input (read-shell-command prompt nil 'matrix-export-viewer-history
                                      (and default (shell-quote-argument default))))
           (viewer (if (string-empty-p (string-trim input))
                       (when default (list default))
                     (split-string-shell-command input)))
           (program (and (car viewer) (executable-find (car viewer)))))
      (unless program
        (user-error "Viewer executable not found"))
      (let ((arguments (append matrix-export--command
                               (list "attachment" (concat "--room=" (car id))
                                     (concat "--event=" (cdr id)))
                               (when matrix-export-download-directory
                                 (list "--directory"
                                       (expand-file-name matrix-export-download-directory)))
                               (when matrix-export-homeserver
                                 (list "--homeserver" matrix-export-homeserver))))
            (output (generate-new-buffer " *matrix-export attachment*")))
        (condition-case problem
            (make-process
             :name "matrix-export attachment" :command arguments :buffer output
             :coding 'utf-8-unix :connection-type 'pipe :noquery t
             :sentinel
             (lambda (process _event)
               (when (memq (process-status process) '(exit signal failed))
                 (unwind-protect
                     (condition-case problem
                         (with-current-buffer output
                           (unless (and (eq (process-status process) 'exit)
                                        (zerop (process-exit-status process)))
                             (error "%s" (string-trim (buffer-string))))
                           (goto-char (point-min))
                           (let ((path (json-parse-buffer)))
                             (unless (and (stringp path) (file-name-absolute-p path)
                                          (file-regular-p path))
                               (error "Invalid attachment download path"))
                             (make-process
                              :name "matrix-export viewer" :noquery t
                              :command (cons program (append (cdr viewer) (list path)))
                              :sentinel
                              (lambda (viewer-process _event)
                                (when (or (memq (process-status viewer-process) '(signal failed))
                                          (and (eq (process-status viewer-process) 'exit)
                                               (not (zerop (process-exit-status viewer-process)))))
                                  (message "Could not open attachment with %s" program))))
                             (message "Saved attachment to %s" path)))
                       (error (message "Matrix attachment: %s" (error-message-string problem))))
                   (kill-buffer output)))))
          (error
           (kill-buffer output)
           (signal (car problem) (cdr problem))))
        (message "Downloading Matrix attachment…")))))

(defun matrix-export--write-sync-log (title details)
  (unless (buffer-live-p matrix-export--sync-log)
    (setq matrix-export--sync-log (generate-new-buffer "*Matrix sync log*"))
    (with-current-buffer matrix-export--sync-log
      (special-mode)))
  (with-current-buffer matrix-export--sync-log
    (let ((inhibit-read-only t))
      (erase-buffer)
      (insert (propertize title 'face 'bold) "\n\n" details)
      (goto-char (point-min))
      (set-buffer-modified-p nil))))

(defun matrix-export--sync-notice (title)
  (message "%s (press Ctrl-C + l to view the log)" title))

(defun matrix-export-view-sync-log ()
  "Show the latest Matrix sync log."
  (interactive)
  (let* ((owner (or matrix-export--sync-log-owner (current-buffer)))
         (log (when (buffer-live-p owner)
                (buffer-local-value 'matrix-export--sync-log owner))))
    (unless (buffer-live-p log)
      (user-error "No Matrix sync log yet"))
    (pop-to-buffer-same-window log)))

(defun matrix-export-sync ()
  "Sync the archive in the background, then refresh the search."
  (interactive)
  (unless (derived-mode-p 'matrix-export-search-mode)
    (user-error "Open Matrix Export before syncing"))
  (unless (and matrix-export--sync-process (process-live-p matrix-export--sync-process))
    (let ((results (current-buffer))
          (output (generate-new-buffer " *matrix-export sync output*")))
      (condition-case problem
          (setq matrix-export--sync-process
                (make-process
                 :name "matrix-export sync"
                 :command (append matrix-export--command '("sync" "--non-interactive")
                                  (when matrix-export-homeserver
                                    (list "--homeserver" matrix-export-homeserver)))
                 :buffer output
                 :connection-type 'pipe
                 :coding 'utf-8-unix
                 :noquery t
                 :sentinel
                 (lambda (process _event)
                   (when (memq (process-status process) '(exit signal failed))
                     (unwind-protect
                         (when (buffer-live-p results)
                           (with-current-buffer results
                             (when (eq matrix-export--sync-process process)
                               (setq matrix-export--sync-process nil)
                               (matrix-export--finish-sync process output))))
                       (kill-buffer output))))))
        (error
         (kill-buffer output)
         (let ((title "Matrix sync could not start"))
           (matrix-export--write-sync-log title (error-message-string problem))
           (matrix-export--sync-notice title)))))
    (force-mode-line-update)))

(defun matrix-export--finish-sync (process output)
  (let* ((status (process-exit-status process))
         (exited (eq (process-status process) 'exit))
         (success (and exited (= status 0)))
         (partial (and exited (= status 2)))
         (title (cond (success "Matrix sync finished")
                      (partial "Matrix sync finished with incomplete results")
                      (exited (format "Matrix sync failed (status %d)" status))
                      (t (format "Matrix sync was interrupted (signal %d)" status)))))
    (matrix-export--write-sync-log title (with-current-buffer output (buffer-string)))
    (unless success
      (matrix-export--sync-notice title))
    (when (or success partial)
      (condition-case problem
          (matrix-export-refresh)
        (error (message "Matrix refresh failed: %s" (error-message-string problem)))))
    (force-mode-line-update)))

(defvar matrix-export-search-mode-map
  (let ((map (make-sparse-keymap)))
    (set-keymap-parent map tabulated-list-mode-map)
    (define-key map (kbd "s") #'matrix-export-search)
    (define-key map (kbd "RET") #'matrix-export-open-message)
    (define-key map (kbd "<return>") #'matrix-export-open-message)
    map))

(define-key matrix-export-search-mode-map (kbd "q") #'matrix-export--quit-search)
(define-key matrix-export-search-mode-map (kbd "t") #'matrix-export-toggle-threads)
(define-key matrix-export-search-mode-map (kbd "TAB") #'matrix-export-toggle-thread)
(define-key matrix-export-search-mode-map (kbd "<tab>") #'matrix-export-toggle-thread)
(define-key matrix-export-search-mode-map (kbd "g") #'matrix-export-sync)
(define-key matrix-export-search-mode-map (kbd "r") #'matrix-export-mark-read)
(define-key matrix-export-search-mode-map (kbd "n") #'matrix-export-expand-room-context)
(define-key matrix-export-search-mode-map (kbd "f") #'matrix-export-show-room)
(define-key matrix-export-search-mode-map (kbd "v") #'matrix-export-view-attachment)
(define-key matrix-export-search-mode-map (kbd "o") #'matrix-export-open-in-element)
(define-key matrix-export-search-mode-map (kbd "C-c l") #'matrix-export-view-sync-log)

(define-derived-mode matrix-export-search-mode tabulated-list-mode "Matrix Search"
  "Browse and search Matrix messages and thread roots."
  (setq tabulated-list-format
        [("When" 17 nil) ("From" 18 nil) ("Space/Room" 30 nil) ("Thread" 0 nil)]
        tabulated-list-padding 0
        matrix-export--threaded t)
  (add-hook 'kill-buffer-hook #'matrix-export--cancel nil t)
  (add-hook 'kill-buffer-hook #'matrix-export--kill-preview nil t)
  (matrix-export--track-selection)
  (tabulated-list-init-header))

(defvar matrix-export-message-mode-map
  (let ((map (make-sparse-keymap)))
    (set-keymap-parent map special-mode-map)
    (define-key map (kbd "q") #'matrix-export--quit)
    map))

(define-key matrix-export-message-mode-map (kbd "C-c l") #'matrix-export-view-sync-log)
(define-key matrix-export-message-mode-map (kbd "o") #'matrix-export-open-in-element)
(define-key matrix-export-message-mode-map (kbd "v") #'matrix-export-view-attachment)

(define-derived-mode matrix-export-message-mode special-mode "Matrix Message"
  "Read an archived Matrix message."
  (visual-line-mode 1)
  (setq mode-line-process '(:eval matrix-export--status))
  (add-hook 'kill-buffer-hook #'matrix-export--cancel nil t)
  (add-hook 'kill-buffer-hook #'matrix-export--delete-message-pane nil t))

;;;###autoload
(defun matrix-export ()
  "Open the local Matrix archive, newest messages first."
  (interactive)
  (let ((directory default-directory)
        (command (matrix-export--cli)))
    (switch-to-buffer (generate-new-buffer "*Matrix Search*"))
    (matrix-export-search-mode)
    (setq default-directory directory
          matrix-export--command command)
    (matrix-export-refresh)))

(dolist (buffer (buffer-list))
  (with-current-buffer buffer
    (when (derived-mode-p 'matrix-export-search-mode)
      (matrix-export--track-selection))))

(provide 'matrix-export)
;;; matrix-export.el ends here
